import psycopg2
import json
import os
import time
import logging
import struct
from multiprocessing import Pool
from datetime import datetime
from collections import namedtuple

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [PID-%(process)d] %(message)s'
)
logger = logging.getLogger()

MessageType = namedtuple('MessageType', ['id', 'name'])
BEGIN = MessageType('B', 'BEGIN')
COMMIT = MessageType('C', 'COMMIT')
RELATION = MessageType('R', 'RELATION')
INSERT = MessageType('I', 'INSERT')
UPDATE = MessageType('U', 'UPDATE')
DELETE = MessageType('D', 'DELETE')

def load_config():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    config_path = os.path.join(script_dir, 'config.json')
    with open(config_path) as f:
        return json.load(f)

def create_db_connection(config):
    return psycopg2.connect(
        host=config['target']['host'],
        port=config['target']['port'],
        dbname=config['target']['database'],
        user=config['target']['user'],
        password=str(config['target']['password'])
    )

def process_file(file_path):
    try:
        config = load_config()
        processor = WalProcessor(config)
        processor.process_single_file(file_path)
        return True
    except Exception as e:
        logger.error(f"Error processing {file_path}: {e}")
        return False

class WalProcessor:
    def __init__(self, config):
        self.config = config
        self.wal_dir = config['replication']['wal_archive_dir']
        self.processed_dir = os.path.join(self.wal_dir, 'processed')
        os.makedirs(self.processed_dir, exist_ok=True)
        self.relations = {}
        self.current_txn = None
        self.conn = create_db_connection(config)

    def process_single_file(self, file_path):
        with self.conn:
            with self.conn.cursor() as cur:
                with open(file_path, 'rb') as f:
                    data = f.read()
                self.process_wal_data(data, cur)
        
        processed_path = os.path.join(
            self.processed_dir, 
            os.path.basename(file_path)
        )
        os.rename(file_path, processed_path)
        logger.info(f"Processed {os.path.basename(file_path)}")

    def process_wal_data(self, data, cursor):
        pos = 0
        while pos < len(data):
            msg_type = chr(data[pos])
            pos += 1

            if msg_type == BEGIN.id:
                self.current_txn = self.parse_begin(data[pos-1:pos+16])
                pos += 16
            elif msg_type == COMMIT.id:
                cursor.connection.commit()
                self.current_txn = None
                pos += 17
            elif msg_type == RELATION.id:
                rel_data = self.parse_relation(data[pos-1:])
                self.relations[rel_data['id']] = rel_data
                pos = len(data)
            elif msg_type in (INSERT.id, UPDATE.id, DELETE.id):
                self.process_change(msg_type, data[pos-1:], cursor)
                pos += 5 + len(data[pos:pos+1024])
            else:
                pos += 1

    def parse_begin(self, data):
        return {
            'lsn': struct.unpack('>Q', data[1:9])[0],
            'timestamp': struct.unpack('>Q', data[9:17])[0]
        }

    def parse_relation(self, data):
        rel_id = struct.unpack('>I', data[1:5])[0]
        ns, payload = data[5:].split(b'\x00', 1)
        name, cols = payload.split(b'\x00', 1)
        return {
            'id': rel_id,
            'namespace': ns.decode(),
            'name': name.decode(),
            'columns': self.parse_columns(cols)
        }

    def parse_columns(self, data):
        num_cols = struct.unpack('>H', data[1:3])[0]
        pos = 3
        columns = []
        for _ in range(num_cols):
            flags = data[pos]
            pos += 1
            name_end = data.index(b'\x00', pos)
            name = data[pos:name_end].decode()
            pos = name_end + 1
            type_id = struct.unpack('>I', data[pos:pos+4])[0]
            pos += 8
            columns.append({
                'name': name,
                'type_id': type_id,
                'optional': bool(flags & 1)
            })
        return columns

    def process_change(self, msg_type, data, cursor):
        rel_id = struct.unpack('>I', data[1:5])[0]
        rel_data = self.relations.get(rel_id)
        if not rel_data or rel_data['name'] not in self.config['source']['tables']:
            return
        target_table = self.config['target']['tables_mapping'].get(
            rel_data['name'], 
            rel_data['name']
        )
        values = self.parse_tuple(data[5:])
        col_names = [c['name'] for c in rel_data['columns']]
        if msg_type == INSERT.id:
            self.apply_insert(cursor, target_table, col_names, values)
        elif msg_type == UPDATE.id:
            self.apply_update(cursor, target_table, col_names, values)
        elif msg_type == DELETE.id:
            self.apply_delete(cursor, target_table, col_names[0], values[0])

    def parse_tuple(self, data):
        num_cols = struct.unpack('>H', data[1:3])[0]
        pos = 3
        values = []
        for _ in range(num_cols):
            col_type = chr(data[pos])
            pos += 1
            if col_type == 'n':
                values.append(None)
            elif col_type == 'u':
                pos += 1
                length = struct.unpack('>I', data[pos:pos+4])[0]
                pos += 4 + length
                values.append(None)
            elif col_type == 't':
                length = struct.unpack('>I', data[pos:pos+4])[0]
                pos += 4
                values.append(data[pos:pos+length].decode())
                pos += length
            elif col_type == 'b':
                length = struct.unpack('>I', data[pos:pos+4])[0]
                pos += 4
                values.append(int.from_bytes(data[pos:pos+length], 'big'))
                pos += length
        return values

    def apply_insert(self, cursor, table, columns, values):
        placeholders = ', '.join(['%s'] * len(values))
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
        cursor.execute(query, values)
        if table == 'host':
            history_data = dict(zip(columns, values))
            history_data['operation'] = 'I'
            self.insert_history(cursor, history_data)

    def apply_update(self, cursor, table, columns, values):
        set_clause = ', '.join([f"{col} = %s" for col in columns])
        query = f"UPDATE {table} SET {set_clause} WHERE {columns[0]} = %s"
        cursor.execute(query, values + [values[0]])
        if table == 'host':
            history_data = dict(zip(columns, values))
            history_data['operation'] = 'U'
            self.insert_history(cursor, history_data)

    def apply_delete(self, cursor, table, id_column, id_value):
        if table == 'host':
            history_data = {id_column: id_value, 'operation': 'D'}
            self.insert_history(cursor, history_data)
        query = f"DELETE FROM {table} WHERE {id_column} = %s"
        cursor.execute(query, [id_value])

    def insert_history(self, cursor, data):
        cursor.execute("""
            INSERT INTO host_history 
            (host_id, name, ip, ram, cpu, address, operation) 
            VALUES (%(host_id)s, %(name)s, %(ip)s, %(ram)s, %(cpu)s, %(address)s, %(operation)s)
        """, data)

    def close(self):
        if hasattr(self, 'conn'):
            self.conn.close()

def main():
    config = load_config()
    max_workers = config['replication'].get('max_workers', os.cpu_count())
    
    wal_dir = config['replication']['wal_archive_dir']
    
    with Pool(processes=max_workers) as pool:
        while True:
            try:
                files = [
                    os.path.join(wal_dir, f)
                    for f in os.listdir(wal_dir)
                    if f.endswith('.bin') and f not in ('last_lsn', 'processed')
                ]
                
                if files:
                    pool.map(process_file, files)
                
                time.sleep(1)
            except KeyboardInterrupt:
                logger.info("Stopping processor...")
                break
            except Exception as e:
                logger.error(f"Main loop error: {e}")
                time.sleep(5)

if __name__ == '__main__':
    main()
