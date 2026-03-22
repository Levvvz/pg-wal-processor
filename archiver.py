import psycopg2
from psycopg2.extras import LogicalReplicationConnection
import os
import time
import logging
import json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger()

def load_config():
    with open('config.json') as f:
        return json.load(f)

config = load_config()
ARCHIVE_DIR = config['replication']['wal_archive_dir']
os.makedirs(ARCHIVE_DIR, exist_ok=True)

def create_replication_slot():
    conn = psycopg2.connect(
        host=config['source']['host'],
        port=config['source']['port'],
        dbname=config['source']['database'],
        user=config['source']['user'],
        password=config['source']['password']
    )
    cursor = conn.cursor()
    slot_name = config['replication']['replication_slot']
    cursor.execute(f"""
        SELECT 1 FROM pg_replication_slots
        WHERE slot_name = '{slot_name}'
    """)
    if not cursor.fetchone():
        logger.info(f"Creating replication slot '{slot_name}'...")
        cursor.execute(f"SELECT pg_create_logical_replication_slot('{slot_name}', 'pgoutput')")
        conn.commit()
    cursor.close()
    conn.close()

def stream_wal_changes():
    try:
        conn = psycopg2.connect(
            host=config['source']['host'],
            port=config['source']['port'],
            dbname=config['source']['database'],
            user=config['source']['user'],
            password=config['source']['password'],
            connection_factory=LogicalReplicationConnection
        )
    except Exception as e:
        logger.error(f"Connection failed: {e}")
        return

    slot_name = config['replication']['replication_slot']
    publication_name = config['replication']['publication_name']
    lsn_file = os.path.join(ARCHIVE_DIR, 'last_lsn')

    with open(lsn_file, 'w') as f:
        f.write('0/0')

    with open(lsn_file, 'r') as f:
        start_lsn = f.read().strip()

    logger.info(f"Starting replication from LSN: {start_lsn}")
    cur = conn.cursor()

    retries = 5
    while retries > 0:
        try:
            cur.start_replication(
                slot_name=slot_name,
                decode=False,
                start_lsn=start_lsn,
                options={
                    'proto_version': '1',
                    'publication_names': publication_name
                }
            )
            logger.info("Replication started successfully")
            break
        except psycopg2.ProgrammingError as e:
            if "publication" in str(e) and "does not exist" in str(e):
                logger.warning("Publication not found, retrying...")
                time.sleep(2)
                retries -= 1
            else:
                logger.error(f"Replication start failed: {e}")
                return

    if retries == 0:
        logger.error("Failed to start replication: publication not found")
        return

    def consume(msg):
        try:
            file_name = f"{msg.data_start}.bin"
            file_path = os.path.join(ARCHIVE_DIR, file_name)

            with open(file_path, 'wb') as f:
                f.write(msg.payload)

            logger.info(f"Saved WAL: {file_name} ({len(msg.payload)} bytes)")

            with open(lsn_file, 'w') as f:
                f.write(str(msg.data_start))

            msg.cursor.send_feedback(flush_lsn=msg.data_start)
        except Exception as e:
            logger.error(f"Error in consume: {e}")
            raise

    logger.info("Starting WAL archiving...")
    try:
        cur.consume_stream(consume)
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}")

if __name__ == '__main__':
    create_replication_slot()
    stream_wal_changes()
