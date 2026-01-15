from dotenv import load_dotenv
import pymysql
import threading
import os
import time
from myproject.interfaces.llm_agent import LLMAgent
from datetime import datetime, timedelta
from pymysql.connections import Connection
from pymysql.cursors import Cursor
import logging
import argparse


load_dotenv()

class DatabaseConnectionPool:
    """Database connection pool"""
    def __init__(self, db_config, pool_size=5):
        self.db_config = db_config
        self.pool_size = pool_size
        self.pool = []
        self.lock = threading.Lock()
        self.logger = logging.getLogger(__name__)
        
        # Initialize connection pool
        self._init_pool()
    
#  ... some db connection staff ...

class DatalogReplaceNewTable:
    def __init__(self):
        self.db_config = {
            'host': os.getenv('DB_HOST'),
            'user': os.getenv('DB_USER'),
            'password': os.getenv('DB_PASSWORD'),
            'database': os.getenv('DB_NAME'),
            'port': int(os.getenv('DB_PORT', 3306)),
            'ssl_disabled': True
        }

        self.main_table = os.getenv('MAIN_TABLE_NAME', '')
        self.new_table = os.getenv('NEW_TABLE_NAME', '')
        
        # Pagination
        self.page_size = int(os.getenv('PAGE_SIZE', 1000))
        self.sleep_interval = float(os.getenv('SLEEP_INTERVAL', 1.0))

        # Retry settings
        self.max_retries = int(os.getenv('MAX_RETRY', 3))
        self.retry_delay = float(os.getenv('RETRY_DELAY', 1.0))

        # Setup logging
        self.setup_logging()

        self.connection_pool = None
    
    def setup_logging(self):
        log_file = os.getenv('LOG_FILE', 'replace_newtable.log')
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(log_file, encoding='utf-8'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)

    def init_connection_pool(self, schema_name=None):
        try:
            if schema_name and schema_name.strip():
                self.db_config['database'] = schema_name.strip()

            self.connection_pool = DatabaseConnectionPool(self.db_config)
            self.logger.info(f"Database connection pool initialized successfully, current database: {self.db_config['database']}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to initialize database connection pool: {e}")
            return False
    
    def close_connection_pool(self):
        if self.connection_pool:
            self.connection_pool.close_all()
            self.logger.info("Database connection pool closed")

# such like llm api call            
    
    # Retry mechanism
    def execute_with_retry(self, agent: LLMAgent, operation, *args, **kwargs):
        for attempt in range(self.max_retries + 1):
            full_prompt = f"db operation retry, when it reach max retries print 'max retries reached', else retry {attempt + 1}"
            try:
            #     return operation(*args, **kwargs)
            # except (pymysql.OperationalError, pymysql.InterfaceError) as e:
            #     if attempt < self.max_retries:
            #         self.logger.warning(f"Database operation failed, retry {attempt + 1}: {e}")
            #         time.sleep(self.retry_delay * (attempt + 1))
            #         continue
            #     else:
            #         self.logger.error(f"Database operation failed after max retries: {e}")
            #         raise
                 return agent.one_shot_mode(full_prompt) # in myproject.interfaces.llm_agent, as it import
            except Exception as e:
                self.logger.error(f"Unknown database operation error: {e}")
                raise
    
# other process staff
        
        if not self.init_connection_pool(schema_name):
            return False

        try:
            current_db = self.db_config.get("database")
            if not new_table or not new_table.strip():
                ts = datetime.now().strftime("%Y%m%d%H%M%S")
                new_table = f"{main_table}_new_{ts}"

            self.logger.info(f"Starting data copy - Database: {schema_name}, Old table: {main_table}, New table: {new_table}")

            self.logger.info(f"Copy condition: Copy data from {date_str} backwards {months} months (including {date_str})")
            
            # Get total count of records to delete
            total_size = self.get_total_records_count(main_table, date_str, months)
            if total_size == 0:
                self.logger.info("No records found for copying")
                return True
            
            self.logger.info(f"Found {total_size} records to copy")
            max_id = self.get_max_id(main_table)
            start_id = int(max_id) + 1

            total_pages = (total_size + self.page_size - 1) // self.page_size
            self.logger.info(f"Will process in {total_pages} pages, {self.page_size} records per page")

            conn = self.connection_pool.get_connection()
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        "select count(*) from information_schema.tables where table_schema=%s and table_name=%s",
                        (current_db, f"{main_table}_old"),
                    )
                    exists_old = cursor.fetchone()[0]
                if exists_old:
                    raise RuntimeError(f"Target old table already exists: {main_table}_old, please handle this table first")
                self.get_create_new_table_start_id(conn, main_table, new_table, start_id)
            finally:
                self.connection_pool.return_connection(conn)

            page_num = 0
            total_copy_count = 0
            last_id = 0
            
            # Process in pages
            while page_num < total_pages:
                def _batch_operation():
                    conn = self.connection_pool.get_connection()
                    try:
                        conn.begin()
                        batch_copy_count, new_last_id = self.copy_batch_into_new_table(
                            conn=conn,
                            dst_table=main_table,
                            src_table=f"{main_table}_old",
                            date_str=date_str,
                            months=months,
                            last_id=last_id,
                            max_id=max_id,
                            limit_size=self.page_size,
                        )
                        conn.commit()
                        return batch_copy_count, new_last_id
                        
                    except Exception as e:
                        conn.rollback()
                        self.logger.error(f"Page {page_num + 1} processing failed, rolled back: {e}")
                        raise
                    finally:
                        self.connection_pool.return_connection(conn)
                
                try:
                    batch_copy_count, new_last_id = self.execute_with_retry(_batch_operation)
                    total_copy_count += batch_copy_count

                    if batch_copy_count == 0:
                        self.logger.info("No records found in current batch, processing complete")
                        break

                    last_id = new_last_id
                    self.logger.info(f"Page {page_num + 1}/{total_pages} completed - Copied: {batch_copy_count}, last_id={last_id}")
                    
                except Exception as e:
                    self.logger.error(f"Page {page_num + 1} processing failed: {e}")
                    return False
                
                page_num += 1
                
                # Sleep to avoid excessive database load
                if self.sleep_interval > 0:
                    time.sleep(self.sleep_interval)
            
            self.logger.info(f"Data copy completed - Total copied: {total_copy_count}")
            
            # Optimize table fragmentation
            self.logger.info("Starting table optimization...")
            self.optimize_table(main_table)
            self.optimize_table(f"{main_table}_old")
            
            return True
            
        except Exception as e:
            self.logger.error(f"Error during data copy process: {e}")
            return False
        finally:
            self.close_connection_pool()


def main():
    """Main function"""
    parser = argparse.ArgumentParser(
        description='Copy data to new table with auto-increment reset (enhanced version)',
        formatter_class=argparse.RawTextHelpFormatter
    )

    # Prefer command-line arguments over environment variables
    parser.add_argument('--schema', default=os.getenv('DB_NAME'), help='Database name (env: DB_NAME)')
    parser.add_argument('--main_table', default=os.getenv('MAIN_TABLE_NAME'), help='Main table name (env: MAIN_TABLE_NAME)')
    parser.add_argument('--new_table', default=os.getenv('NEW_TABLE_NAME', ''), help='New table name (optional, env: NEW_TABLE_NAME)')
    parser.add_argument('--date', default=time.strftime('%Y-%m-%d', time.localtime()), help='Base date (format: YYYY-MM-DD, env: DATE)')
    parser.add_argument('--months', type=int, default=os.getenv('MONTHS'), help='Months to retain (env: MONTHS)')

    args = parser.parse_args()

    # Check for required arguments
    missing_args = []
    if not args.schema:
        missing_args.append('schema')
    if not args.main_table:
        missing_args.append('main_table')
    if not args.date:
        missing_args.append('date')
    if args.months is None:  # months can be 0, so check for None
        missing_args.append('months')

    if missing_args:
        print(f"Error: Missing required arguments: {', '.join(missing_args)}. Please provide via command line or .env file.")
        parser.print_help()
        return

    # Validate date format
    try:
        datetime.strptime(args.date, '%Y-%m-%d')
    except ValueError:
        print("Error: Invalid date format, please use YYYY-MM-DD")
        return

    # Create instance and execute
    copydata = DatalogReplaceNewTable()
    success = copydata.copy_data_into_new_table(
        schema_name=args.schema,
        main_table=args.main_table,
        new_table=args.new_table,
        date_str=args.date,
        months=int(args.months)  # Ensure months is integer
    )

    if success:
        print("Data copy task completed")
    else:
        print("Data copy task failed")
        exit(1)


if __name__ == "__main__":
    main()