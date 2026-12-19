import os
import time
import pandas as pd
from dotenv import load_dotenv
import psycopg2
import psycopg2.extras
from rich.console import Console
from rich.panel import Panel
from rich.progress import (
    Progress,
    SpinnerColumn,
    TextColumn,
    BarColumn,
    TimeElapsedColumn,
)
from rich.status import Status

console = Console()


class StatusManager:
    """Manager for Rich status displays to prevent multiple live displays error"""

    _active = False

    @classmethod
    def status(cls, message, spinner="dots"):
        """Create a status display with proper checking to prevent conflicts"""
        # Return a dummy context manager if a status is already active
        if cls._active:
            return DummyStatus(message)

        status = Status(message, spinner=spinner, console=console)
        cls._active = True

        # Create a wrapper to handle the status properly
        class StatusWrapper:
            def __enter__(self):
                status.__enter__()
                return status

            def __exit__(self, exc_type, exc_val, exc_tb):
                StatusManager._active = False
                return status.__exit__(exc_type, exc_val, exc_tb)

        return StatusWrapper()


class DummyStatus:
    """A dummy status that does nothing to prevent errors when nested"""

    def __init__(self, message):
        self.message = message

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def update(self, message):
        pass


class DatabaseManager:
    """
    DatabaseManager: A class for managing PostgreSQL database connections and operations.
    This class handles database connectivity, query execution, and data operations for the MINDS application.
    It provides methods to query data, retrieve database schema information, and update the database with
    new information from external files.
    Parameters
    ----------
    dotenv_path : str, optional
        Path to the .env file containing database credentials (default is ".env")
    Attributes
    ----------
    config : dict
        Database connection configuration parameters
    connection : psycopg2.extensions.connection
        Active connection to the PostgreSQL database
    Methods
    -------
    connect_to_db(config)
        Establishes connection to PostgreSQL database using provided configuration
    execute(query, use_status=True)
        Executes SQL query and returns results as a pandas DataFrame
    get_minds_cohort(query, use_status=True)
        Retrieves and processes MINDS cohort data using provided query
    get_gdc_cohort(gdc_cohort, use_status=True)
        Retrieves and processes GDC cohort data from a file
    get_tables(use_status=True)
        Returns list of tables in the connected database
    get_columns(table, use_status=True)
        Returns column names for a specified table
    update(temp_folder)
        Updates database with data from CSV/TSV files in the specified folder
    Notes
    -----
    - Database settings come from .env (HOST, PORT, DB_USER, PASSWORD, DATABASE) or from MINDS_DB_* variables
    - The connection opens on first use; libpq's PGSSLMODE and PGSSLROOTCERT apply to it
    - Requires pandas and psycopg2 packages
    - Visual progress reporting through rich library's console and progress features
    - Automatically cleans up temporary files after database updates
    """

    def __init__(self, dotenv_path=".env"):
        # HOST, PORT, ... are generic names that other programs set, so only .env supplies them. MINDS_DB_HOST,
        # MINDS_DB_PORT, MINDS_DB_USER, MINDS_DB_PASSWORD and MINDS_DB_NAME, if set, take precedence.
        os.environ.pop("HOST", None)
        os.environ.pop("PORT", None)
        os.environ.pop("DB_USER", None)
        os.environ.pop("PASSWORD", None)
        os.environ.pop("DATABASE", None)
        load_dotenv(dotenv_path=dotenv_path)
        self.config = {
            "host": os.getenv("MINDS_DB_HOST") or os.getenv("HOST"),
            "port": os.getenv("MINDS_DB_PORT") or os.getenv("PORT"),
            "user": os.getenv("MINDS_DB_USER") or os.getenv("DB_USER"),
            "password": os.getenv("MINDS_DB_PASSWORD") or os.getenv("PASSWORD"),
            "database": os.getenv("MINDS_DB_NAME") or os.getenv("DATABASE"),
        }
        self._connection = None

    @property
    def connection(self):
        """The database connection, opened on first use so that importing med_minds needs no database."""
        if self._connection is None:
            with StatusManager.status("[bold blue]Connecting to database...") as status:
                self._connection = self.connect_to_db(self.config)
                if self._connection is None:
                    status.update("[bold red]Database connection failed")
                    raise ConnectionError(
                        "Can't connect to the MINDS database: check .env or the MINDS_DB_* variables"
                    )
                status.update("[bold green]Database connection established")
        return self._connection

    def connect_to_db(self, config):
        """Connect to PostgreSQL database."""
        try:
            connection = psycopg2.connect(
                host=config["host"],
                database=config["database"],
                user=config["user"],
                password=config["password"],
                port=config.get("port", 5432),  # PostgreSQL default port
            )
            return connection
        except psycopg2.Error as e:
            console.print(f"[bold red]Error connecting to PostgreSQL database:[/] {e}")
            return None

    def execute(self, query, use_status=True):
        try:
            cursor = self.connection.cursor(cursor_factory=psycopg2.extras.DictCursor)
            if use_status:
                with StatusManager.status("[bold blue]Executing query...") as status:
                    cursor.execute(query)
                    status.update("[bold green]Query executed successfully")
            else:
                cursor.execute(query)
            return pd.DataFrame(
                cursor.fetchall(), columns=[desc[0] for desc in cursor.description]
            )
        except psycopg2.Error as e:
            console.print(f"[bold red]Error executing query:[/] {e}")
            raise

    def get_minds_cohort(self, query, use_status=True):
        if use_status:
            with StatusManager.status(
                "[bold blue]Retrieving MINDS cohort..."
            ) as status:
                df = self.execute(query, use_status=False)
                cohort = df.groupby("cases_case_id")["cases_submitter_id"].unique()
                status.update(f"[bold green]Retrieved {len(cohort)} cohort entries")
        else:
            df = self.execute(query, use_status=False)
            cohort = df.groupby("cases_case_id")["cases_submitter_id"].unique()
        return cohort

    def get_gdc_cohort(self, gdc_cohort, use_status=True):
        if use_status:
            with StatusManager.status("[bold blue]Retrieving GDC cohort...") as status:
                cohort = pd.read_csv(gdc_cohort, sep="\t", dtype=str)
                query = f"""
                    SELECT cases_case_id, cases_submitter_id 
                    FROM clinical 
                    WHERE cases_case_id IN ({",".join([f"'{i}'" for i in cohort["id"]])})
                """
                df = self.execute(query, use_status=False)
                cohort = df.groupby("cases_case_id")["cases_submitter_id"].unique()
                status.update(f"[bold green]Retrieved {len(cohort)} cohort entries")
        else:
            cohort = pd.read_csv(gdc_cohort, sep="\t", dtype=str)
            query = f"""
                SELECT cases_case_id, cases_submitter_id 
                FROM clinical 
                WHERE cases_case_id IN ({",".join([f"'{i}'" for i in cohort["id"]])})
            """
            df = self.execute(query, use_status=False)
            cohort = df.groupby("cases_case_id")["cases_submitter_id"].unique()
        return cohort

    def get_tables(self, use_status=True):
        query = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """
        if use_status:
            with StatusManager.status(
                "[bold blue]Retrieving database tables..."
            ) as status:
                tables_in_db = self.execute(query, use_status=False)
                tables = tables_in_db["table_name"]
                status.update(f"[bold green]Retrieved {len(tables)} database tables")
        else:
            tables_in_db = self.execute(query, use_status=False)
            tables = tables_in_db["table_name"]
        return tables

    def get_columns(self, table, use_status=True):
        query = f"""
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_name = '{table}'
        """
        if use_status:
            with StatusManager.status(
                f"[bold blue]Retrieving columns for table '{table}'..."
            ) as status:
                columns = self.execute(query, use_status=False)
                status.update(f"[bold green]Retrieved {len(columns)} columns")
        else:
            columns = self.execute(query, use_status=False)
        return columns["column_name"]

    def update(self, temp_folder):
        """Replace each table with the TSV of the same name in temp_folder, in one transaction.

        Each file loads into a staging table that replaces the live table just before the commit, so a rerun
        never duplicates rows (the tables have no keys) and queries aren't blocked while the data loads.
        Tables without a file in temp_folder are left as they are.
        """
        if not os.path.exists(temp_folder):
            os.makedirs(temp_folder)

        console.print("[bold blue]Uploading new data to the database")

        try:
            files = os.listdir(temp_folder)
            if not files:
                raise ValueError(f"No files to load in {temp_folder}")

            loaded = []
            with Progress(
                SpinnerColumn(),
                TextColumn("[bold blue]{task.description}"),
                BarColumn(),
                TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
                TimeElapsedColumn(),
                console=console,
            ) as progress:
                overall_task = progress.add_task(
                    "[yellow]Processing files...", total=len(files)
                )

                for file in files:
                    table_name = file.split(".")[0]
                    staging = f"{table_name}__new"
                    df = pd.read_csv(f"{temp_folder}/{file}", sep="\t", dtype=str, na_values=["'--"])

                    # Sanitize column names
                    df.columns = [
                        col.replace(".", "_").replace(" ", "_").replace("-", "_")
                        for col in df.columns
                    ]
                    columns = ", ".join(f'"{col}" TEXT' for col in df.columns)
                    rows = df.astype(object).where(df.notna(), None).itertuples(index=False, name=None)

                    progress.update(
                        overall_task, description=f"[cyan]Loading {table_name} ({len(df)} rows)"
                    )
                    with self.connection.cursor() as cursor:
                        cursor.execute(f"DROP TABLE IF EXISTS {staging}")
                        cursor.execute(f"CREATE TABLE {staging} ({columns})")
                        psycopg2.extras.execute_values(
                            cursor, f"INSERT INTO {staging} VALUES %s", rows, page_size=1000
                        )
                    loaded.append(table_name)
                    progress.update(overall_task, advance=1)

            # Swap the new tables in. The locks this takes on the live tables last only until the commit.
            with self.connection.cursor() as cursor:
                for table_name in loaded:
                    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
                    cursor.execute(f"ALTER TABLE {table_name}__new RENAME TO {table_name}")
            self.connection.commit()
            console.print(
                Panel(
                    "[bold green]✓ Database update completed successfully!",
                    title="Success",
                    border_style="green",
                )
            )

        except Exception as e:
            self.connection.rollback()
            console.print(
                Panel(
                    f"[bold red]Error during update: {e}",
                    title="Database Update Failed",
                    border_style="red",
                )
            )
            raise
        finally:
            with StatusManager.status(
                "[bold yellow]Cleaning up temporary files..."
            ) as status:
                try:
                    # Safer directory cleanup
                    for root, dirs, files in os.walk(temp_folder, topdown=False):
                        for file in files:
                            try:
                                os.remove(os.path.join(root, file))
                            except Exception as e:
                                console.print(
                                    f"[yellow]Failed to remove file {file}: {e}"
                                )
                        for dir in dirs:
                            try:
                                os.rmdir(os.path.join(root, dir))
                            except Exception as e:
                                console.print(
                                    f"[yellow]Failed to remove directory {dir}: {e}"
                                )
                    if os.path.exists(temp_folder):
                        try:
                            os.rmdir(temp_folder)
                            status.update(
                                "[bold green]Temporary files cleaned up successfully"
                            )
                        except Exception as e:
                            status.update(
                                f"[bold yellow]Partially cleaned up - some files remain: {e}"
                            )
                except Exception as e:
                    status.update(f"[bold red]Error during cleanup: {e}")


class AthenaManager(DatabaseManager):
    """Query the MINDS data lake on AWS through Amazon Athena, instead of PostgreSQL.

    Set MINDS_BACKEND=athena to use it. MINDS_ATHENA_WORKGROUP (default "minds") and
    MINDS_ATHENA_DATABASE (default "minds") pick the workgroup and Glue database; AWS credentials
    and region come from the usual AWS settings. The lake has the PostgreSQL tables, with the same
    columns, plus gdc_files, idc_series and the cross-source cases and files tables. It refreshes
    itself, so update() isn't needed. Needs boto3: pip install "med-minds[aws]".
    """

    def __init__(self, workgroup=None, database=None):
        load_dotenv(".env")
        self.workgroup = workgroup or os.getenv("MINDS_ATHENA_WORKGROUP", "minds")
        self.database = database or os.getenv("MINDS_ATHENA_DATABASE", "minds")
        self._clients = None

    def _aws(self):
        if self._clients is None:
            import boto3

            self._clients = boto3.client("athena"), boto3.client("s3")
        return self._clients

    def execute(self, query, use_status=True):
        """Run a query in Athena and return the result as a DataFrame of strings."""
        athena, s3 = self._aws()
        query_id = athena.start_query_execution(
            QueryString=query,
            WorkGroup=self.workgroup,
            QueryExecutionContext={"Database": self.database},
        )["QueryExecutionId"]
        while True:
            execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
            state = execution["Status"]["State"]
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(0.5)
        if state != "SUCCEEDED":
            raise RuntimeError(f"Athena query {state.lower()}: {execution['Status'].get('StateChangeReason', '')}")
        bucket, key = execution["ResultConfiguration"]["OutputLocation"].removeprefix("s3://").split("/", 1)
        body = s3.get_object(Bucket=bucket, Key=key)["Body"]
        return pd.read_csv(body, dtype=str, keep_default_na=False, na_values=[""])

    def get_tables(self, use_status=True):
        return self.execute(
            f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{self.database}'"
        )["table_name"]

    def get_columns(self, table, use_status=True):
        return self.execute(
            "SELECT column_name FROM information_schema.columns "
            f"WHERE table_schema = '{self.database}' AND table_name = '{table}'"
        )["column_name"]

    def update(self, temp_folder):
        raise NotImplementedError("The AWS data lake refreshes itself every 12 hours; there's nothing to load.")
