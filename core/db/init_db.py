import pandas as pd
import os
import sys
from sqlalchemy import text
from datetime import datetime

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import balps.mssql_mgr


class init_db:
    DATABASE_NAMES = ("BALPS", "BALPS_ALARM")

    def __init__(self):
        sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from balps.log_mgr import logging_api

        """
        DB connection initizliation 

        Args:
            None

        Returns:
            None

        Example:
            >>> init_db_obj = init_db()
        """
        try:
            self.logger = logging_api(filename=os.path.join("logs", f"{os.path.splitext(os.path.basename(sys.argv[0]))[0]}"), backup_count=7)
            self.logging = self.logger.get_logger()  # Create influxdb and mssql object
            self.mssql_obj = balps.mssql_mgr.mssql_api(db="master")
            self.mssql_obj.create_db_connect_pd()
        except Exception:
            self.logging.error(f"DB initialization failed\n{self.logger.get_slim_error_log()}")

    def create_database(self):
        try:
            engine = getattr(self.mssql_obj, "engine", None)

            if engine is None:
                engine = getattr(self.mssql_obj, "engine_pd", None)

            if engine is None:
                raise RuntimeError("Not found SQLAlchemy engine")

            with engine.connect().execution_options(
                isolation_level="AUTOCOMMIT"
            ) as conn:
                data_dir = conn.scalar(text(
                    "SELECT CONVERT(nvarchar(4000), "
                    "SERVERPROPERTY('InstanceDefaultDataPath'))"
                ))

                log_dir = conn.scalar(text(
                    "SELECT CONVERT(nvarchar(4000), "
                    "SERVERPROPERTY('InstanceDefaultLogPath'))"
                ))

                if not data_dir:
                    raise RuntimeError("Not found SQL Server data path")

                if not log_dir:
                    log_dir = data_dir

                for database_name in self.DATABASE_NAMES:
                    exists = conn.scalar(
                        text("SELECT DB_ID(:database_name)"),
                        {"database_name": database_name},
                    )

                    if exists is not None:
                        self.logging.info(
                            f"{database_name} database already exists"
                        )
                        continue

                    timestamp = datetime.now().strftime(
                        "%Y%m%d_%H%M%S_%f"
                    )
                    logical_name = f"{database_name}_{timestamp}"
                    data_file = os.path.join(
                        data_dir.rstrip("\\/"),
                        f"{logical_name}.mdf"
                    )
                    log_logical_name = f"{logical_name}_log"
                    log_file = os.path.join(
                        log_dir.rstrip("\\/"),
                        f"{log_logical_name}.ldf"
                    )

                    # Database names are fixed constants above, not user input.
                    create_sql = f"""
                    CREATE DATABASE [{database_name}]
                    ON PRIMARY
                    (
                        NAME = N'{logical_name}',
                        FILENAME = N'{data_file.replace("'", "''")}'
                    )
                    LOG ON
                    (
                        NAME = N'{log_logical_name}',
                        FILENAME = N'{log_file.replace("'", "''")}'
                    )
                    """

                    conn.exec_driver_sql(create_sql)
                    self.logging.info(
                        f"{database_name} database created: {data_file}"
                    )

            self.mssql_obj = balps.mssql_mgr.mssql_api(db="BALPS")
            self.mssql_obj.create_db_connect_pd()
            self.alarm_mssql_obj = balps.mssql_mgr.mssql_api(
                db="BALPS_ALARM"
            )
            self.alarm_mssql_obj.create_db_connect_pd()
            self.logging.info("Connected to BALPS and BALPS_ALARM successfully")

        except Exception:
            self.logging.error(
                f"create_database failed\n{self.logger.get_slim_error_log()}"
            )

    PARTITION_HISTORY_MONTHS = 24
    PARTITION_FUTURE_MONTHS = 120

    @classmethod
    def _monthly_table_sql(cls, table_name, time_column, id_column, scale, table_ddl):
        """Build SQL for a new monthly partitioned table with a global ID primary key."""
        function = f"PF_{table_name}_Monthly"
        scheme = f"PS_{table_name}_Monthly"
        index = f"CX_{table_name}_Monthly"
        # All identifiers and table DDL are fixed internal schema definitions.
        create_table = table_ddl.strip() + f"""
        CREATE CLUSTERED INDEX [{index}]
            ON [dbo].[{table_name}] ([{time_column}], [{id_column}])
            ON [{scheme}] ([{time_column}]);
        """
        escaped_ddl = create_table.replace("'", "''")
        return f"""
        IF OBJECT_ID(N'dbo.{table_name}', N'U') IS NULL
        BEGIN
            DECLARE @OwnTransaction bit = 0;
            BEGIN TRY
                IF @@TRANCOUNT = 0
                BEGIN
                    BEGIN TRANSACTION;
                    SET @OwnTransaction = 1;
                END;

                -- Precreate monthly boundaries including historical backfill.
                DECLARE @Month date = DATEFROMPARTS(YEAR(GETDATE()), MONTH(GETDATE()), 1);
                DECLARE @Boundary date = DATEADD(MONTH, -{cls.PARTITION_HISTORY_MONTHS}, @Month);
                DECLARE @EndDate date = DATEADD(MONTH, {cls.PARTITION_FUTURE_MONTHS} + 1, @Month);
                DECLARE @Values nvarchar(max) = N'';
                DECLARE @SQL nvarchar(max);

                IF NOT EXISTS (
                    SELECT 1 FROM sys.partition_functions
                    WHERE name = N'{function}'
                )
                BEGIN
                    WHILE @Boundary <= @EndDate
                    BEGIN
                        SET @Values = @Values +
                            CASE WHEN @Values = N'' THEN N'' ELSE N',' END +
                            QUOTENAME(CONVERT(char(8), @Boundary, 112), CHAR(39));
                        SET @Boundary = DATEADD(MONTH, 1, @Boundary);
                    END;

                    SET @SQL = N'CREATE PARTITION FUNCTION [{function}]
                        (datetime2({scale})) AS RANGE RIGHT FOR VALUES (' + @Values + N');';
                    EXEC sys.sp_executesql @SQL;
                END;

                -- Validate the type and direction of any existing function.
                IF NOT EXISTS (
                    SELECT 1 FROM sys.partition_functions AS F
                    JOIN sys.partition_parameters AS P ON P.function_id = F.function_id
                    WHERE F.name = N'{function}'
                      AND F.boundary_value_on_right = 1
                      AND P.system_type_id = TYPE_ID(N'datetime2')
                      AND P.scale = {scale}
                )
                    THROW 50001, 'Incompatible partition function: {function}.', 1;

                IF NOT EXISTS (
                    SELECT 1 FROM sys.partition_schemes WHERE name = N'{scheme}'
                )
                    EXEC sys.sp_executesql N'CREATE PARTITION SCHEME [{scheme}]
                        AS PARTITION [{function}] ALL TO ([PRIMARY]);';

                IF NOT EXISTS (
                    SELECT 1 FROM sys.partition_schemes AS S
                    JOIN sys.partition_functions AS F ON F.function_id = S.function_id
                    WHERE S.name = N'{scheme}' AND F.name = N'{function}'
                )
                    THROW 50002, 'Incompatible partition scheme: {scheme}.', 1;

                -- Create the new table and its partitioned clustered index.
                EXEC sys.sp_executesql N'{escaped_ddl}';

                IF @OwnTransaction = 1
                    COMMIT TRANSACTION;
            END TRY
            BEGIN CATCH
                IF @OwnTransaction = 1 AND XACT_STATE() <> 0
                    ROLLBACK TRANSACTION;
                THROW;
            END CATCH;
        END;
        """

    def create_tables(self):
        """
        Create watchdog, task ,server map, rackstatus table

        Args:
            None

        Returns:
            None

        Example:
            >>> init_db_obj = init_db()
            >>> init_db_obj.create_tables()
        """
        try:
            queries = [
                """
                IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Watchdog')
                CREATE TABLE [dbo].[Watchdog](
                    [watchdog_id] [bigint] IDENTITY(1,1)  NOT NULL PRIMARY KEY CLUSTERED,
                    [datetime] [datetime2](7) NULL,
                    [app_name] [varchar](64) NULL,
                    [app_uuid] [varchar](64) NULL,
                    [launch_command] [varchar](64) NULL,
                    [last_exec_time] [datetime2](7) NULL,
                    [pid] [bigint] NULL,
                    [active] [bit] NULL,
                    [is_delete] [bit] NULL
                ) ON [PRIMARY]
                """,            
                self._monthly_table_sql("Task", "datetime", "task_id", 7, """
                CREATE TABLE [dbo].[Task](
                    [task_id] [bigint] IDENTITY(1,1) NOT NULL,
                    [datetime] [datetime2](7) NULL,
                    [sh_id] [int] NULL,
                    [task_name] [varchar](64) NULL,
                    [task_uuid] [varchar](64) NULL,
                    [description] [varchar](256) NULL,
                    [last_exec_time] [datetime2](7) NULL,
                    [launch_command] [varchar](128) NULL,
                    [pid] [bigint] NULL,
                    [ttl] [bigint] NULL,
                    [active] [bit] NULL,
                    [is_delete] [bit] NULL,
                    [pallet_info] [varchar](max) NULL,
                    [step_info] [varchar](max) NULL,
                    [task_step] [smallint] NULL,
                    [task_ack] [bit] NULL,
                    CONSTRAINT [PK_Task] PRIMARY KEY NONCLUSTERED ([task_id]) ON [PRIMARY]
                ) ON [PS_Task_Monthly]([datetime]);
                """),
                """
                IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'ServerMap')
                CREATE TABLE [dbo].[ServerMap](
                    [datetime] [datetime2](7) NULL,
                    [StoreHouseID] [int] NULL,
                    [PalletID] [varchar](20) NULL,
                    [SerialBoardID] [varchar](20) NULL,
                    [ProtectBoardID] [varchar](20) NULL,
                    [PalletPosition] [varchar](1) NULL,
                    [Position] [int] NULL,
                    [QRCODEID] [varchar](20) NULL
                ) ON [PRIMARY]
                """,
                """
                IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'CCSMap')
                CREATE TABLE [dbo].[CCSMap](
                    [StoreHouseID] [int] NULL,
                    [PalletID] [varchar](20) NULL,
                    [SerialBoardID] [varchar](20) NULL,
                    [ProtectBoardID] [varchar](20) NULL,
                    [PalletPosition] [varchar](1) NULL,
                    [Position] [int] NULL,
                    [QRCODEID] [varchar](20) NULL
                ) ON [PRIMARY]
                """,
                """
                IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'RackStatus')
                CREATE TABLE [dbo].[RackStatus](
                    [rack_status_id] [bigint] IDENTITY(1,1) NOT NULL,
                    [rack_id] [smallint] NULL,
                    [pallet_id] [nvarchar](50) NULL,
                    [pallet_status] [smallint] NOT NULL,
                    [last_update_time] [datetime2](7) NULL,
                CONSTRAINT [PK_RackStatus] PRIMARY KEY CLUSTERED 
                (
                    [rack_status_id] ASC
                )WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
                ) ON [PRIMARY]
                """,
                self._monthly_table_sql("MeasSessionIndex", "StartTime", "SessionIndexID", 3, """
                    CREATE TABLE [dbo].[MeasSessionIndex](
                        [SessionIndexID] [bigint] IDENTITY(1,1) NOT NULL,
                        [QRCode] [varchar](32) NOT NULL,
                        [StartTime] [datetime2](3) NOT NULL,
                        [SerialBoardID] [varchar](16) NOT NULL,
                        [ProtectBoardID] [varchar](16) NOT NULL,
                        [StoreHouseID] [int] NOT NULL,
                        [PalletPosition] [varchar](1) NOT NULL,
                        [PositionID] [int] NOT NULL,
                        [CreatedAt] [datetime2](3) NOT NULL
                            CONSTRAINT [DF_MeasSessionIndex_CreatedAt] DEFAULT SYSUTCDATETIME(),
                        [PalletID] [varchar](16) NOT NULL,
                        CONSTRAINT [PK_MeasSessionIndex] PRIMARY KEY NONCLUSTERED
                        (
                            [SessionIndexID] ASC
                        ) ON [PRIMARY]
                    ) ON [PS_MeasSessionIndex_Monthly]([StartTime]);
                """),
                """
                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_QRCode'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_QRCode]
                    ON [dbo].[MeasSessionIndex] ([QRCode] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_StartTime'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_StartTime]
                    ON [dbo].[MeasSessionIndex] ([StartTime] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_SerialBoardID'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_SerialBoardID]
                    ON [dbo].[MeasSessionIndex] ([SerialBoardID] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_ProtectBoardID'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_ProtectBoardID]
                    ON [dbo].[MeasSessionIndex] ([ProtectBoardID] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_StoreHouseID'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_StoreHouseID]
                    ON [dbo].[MeasSessionIndex] ([StoreHouseID] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_PalletPosition'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_PalletPosition]
                    ON [dbo].[MeasSessionIndex] ([PalletPosition] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_PositionID'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_PositionID]
                    ON [dbo].[MeasSessionIndex] ([PositionID] ASC)

                IF NOT EXISTS (
                    SELECT * FROM sys.indexes
                    WHERE name = 'IX_MeasSessionIndex_PalletID'
                        AND object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]')
                )
                CREATE NONCLUSTERED INDEX [IX_MeasSessionIndex_PalletID]
                    ON [dbo].[MeasSessionIndex] ([PalletID] ASC)
                """,
            ]

            self.mssql_obj.create_db_table(queries)

            alarm_mssql_obj = getattr(self, "alarm_mssql_obj", None)
            if alarm_mssql_obj is None:
                alarm_mssql_obj = balps.mssql_mgr.mssql_api(
                    db="BALPS_ALARM"
                )
                alarm_mssql_obj.create_db_connect_pd()
                self.alarm_mssql_obj = alarm_mssql_obj

            alarm_queries = [
                """
                /* Migrate the AlarmMonitor layout created by older builds. */
                IF EXISTS (
                    SELECT *
                    FROM sys.tables
                    WHERE name = 'AlarmMonitor'
                      AND schema_id = SCHEMA_ID('dbo')
                )
                BEGIN
                    IF EXISTS (
                        SELECT *
                        FROM sys.columns
                        WHERE object_id = OBJECT_ID(N'[dbo].[AlarmMonitor]')
                          AND name = 'alarm_uuid'
                          AND TYPE_NAME(user_type_id) = 'uniqueidentifier'
                    )
                    BEGIN
                        ALTER TABLE [dbo].[AlarmMonitor]
                            ADD [alarm_uuid_new] [varchar](16) NULL;

                        EXEC sys.sp_executesql N'
                            UPDATE [dbo].[AlarmMonitor]
                            SET [alarm_uuid_new] =
                                CONVERT(char(8), COALESCE([alarm_datetime], GETDATE()), 112)
                                + RIGHT(
                                    ''00000000'' +
                                    CONVERT(varchar(20), ABS(CONVERT(bigint, CHECKSUM(NEWID())))),
                                    8
                                );
                        ';

                        DECLARE @alarm_uuid_default sysname;
                        DECLARE @drop_constraint_sql nvarchar(512);
                        SELECT @alarm_uuid_default = dc.name
                        FROM sys.default_constraints AS dc
                        INNER JOIN sys.columns AS c
                            ON c.object_id = dc.parent_object_id
                           AND c.column_id = dc.parent_column_id
                        WHERE dc.parent_object_id = OBJECT_ID(N'[dbo].[AlarmMonitor]')
                          AND c.name = 'alarm_uuid';

                        IF @alarm_uuid_default IS NOT NULL
                        BEGIN
                            SET @drop_constraint_sql =
                                N'ALTER TABLE [dbo].[AlarmMonitor] DROP CONSTRAINT '
                                + QUOTENAME(@alarm_uuid_default);
                            EXEC sys.sp_executesql @drop_constraint_sql;
                        END

                        ALTER TABLE [dbo].[AlarmMonitor]
                            DROP COLUMN [alarm_uuid];

                        EXEC sp_rename
                            N'[dbo].[AlarmMonitor].[alarm_uuid_new]',
                            N'alarm_uuid',
                            N'COLUMN';

                        ALTER TABLE [dbo].[AlarmMonitor]
                            ALTER COLUMN [alarm_uuid] [varchar](16) NOT NULL;
                    END

                    IF COL_LENGTH(N'dbo.AlarmMonitor', N'datetime') IS NOT NULL
                        ALTER TABLE [dbo].[AlarmMonitor] DROP COLUMN [datetime];

                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [alarm_datetime] [datetime2](7) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [storehouse_id] [int] NOT NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [pallet_position] [varchar](8) NOT NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [serialboard_id] [varchar](16) NOT NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [position_id] [nvarchar](32) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [status] [bigint] NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [qrcode] [nvarchar](128) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [return_code] [nvarchar](16) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [voltage] [nvarchar](64) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [temperature] [nvarchar](64) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [current] [decimal](12,3) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [protectboard_id] [varchar](16) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [error_code] [nvarchar](32) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [error_value] [nvarchar](128) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [wire_voltage] [nvarchar](64) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [wire_voltage_status] [nvarchar](128) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [error_code_curr] [varchar](8) NULL;
                    ALTER TABLE [dbo].[AlarmMonitor]
                        ALTER COLUMN [error_value_curr] [decimal](12,3) NULL;
                END
                """,
                """
                IF NOT EXISTS (
                    SELECT *
                    FROM sys.tables
                    WHERE name = 'AlarmMonitor'
                      AND schema_id = SCHEMA_ID('dbo')
                )
                BEGIN
                    CREATE TABLE [dbo].[AlarmMonitor](
                        [alarm_id] [bigint] IDENTITY(1,1) NOT NULL,
                        [alarm_uuid] [varchar](16) NOT NULL,
                        [alarm_datetime] [datetime2](7) NULL,
                        [storehouse_id] [int] NOT NULL,
                        [pallet_position] [varchar](8) NOT NULL,
                        [serialboard_id] [varchar](16) NOT NULL,
                        [position_id] [nvarchar](32) NULL,
                        [status] [bigint] NULL,
                        [qrcode] [nvarchar](128) NULL,
                        [return_code] [nvarchar](16) NULL,
                        [voltage] [nvarchar](64) NULL,
                        [temperature] [nvarchar](64) NULL,
                        [current] [decimal](12,3) NULL,
                        [protectboard_id] [varchar](16) NULL,
                        [error_code] [nvarchar](32) NULL,
                        [error_value] [nvarchar](128) NULL,
                        [wire_voltage] [nvarchar](64) NULL,
                        [wire_voltage_status] [nvarchar](128) NULL,
                        [error_code_curr] [varchar](8) NULL,
                        [error_value_curr] [decimal](12,3) NULL,
                        CONSTRAINT [PK_AlarmMonitor]
                            PRIMARY KEY CLUSTERED ([alarm_id] ASC)
                    ) ON [PRIMARY]
                END

                IF EXISTS (
                    SELECT *
                    FROM sys.indexes
                    WHERE name = 'UX_AlarmMonitor_SerialBoardID'
                      AND object_id = OBJECT_ID(N'[dbo].[AlarmMonitor]')
                )
                DROP INDEX [UX_AlarmMonitor_SerialBoardID]
                    ON [dbo].[AlarmMonitor]

                IF NOT EXISTS (
                    SELECT *
                    FROM sys.indexes
                    WHERE name = 'IX_AlarmMonitor_SerialBoardID'
                      AND object_id = OBJECT_ID(N'[dbo].[AlarmMonitor]')
                )
                CREATE NONCLUSTERED INDEX
                    [IX_AlarmMonitor_SerialBoardID]
                    ON [dbo].[AlarmMonitor] ([serialboard_id] ASC)

                IF NOT EXISTS (
                    SELECT *
                    FROM sys.indexes
                    WHERE name = 'UX_AlarmMonitor_AlarmUUID'
                      AND object_id = OBJECT_ID(N'[dbo].[AlarmMonitor]')
                )
                CREATE UNIQUE NONCLUSTERED INDEX
                    [UX_AlarmMonitor_AlarmUUID]
                    ON [dbo].[AlarmMonitor] ([alarm_uuid] ASC)
                """,
            ]
            if not alarm_mssql_obj.create_db_table(alarm_queries):
                raise RuntimeError("AlarmMonitor schema initialization failed")
            self.logging.info("create_tables successfull")
        except Exception:
            self.logging.error(f"create_tables failed\n{self.logger.get_slim_error_log()}")

    def delete_tables(self):
        """
        Create watchdog, task and server map table

        Args:
            None

        Returns:
            None

        Example:
            >>> init_db_obj = init_db()
            >>> init_db_obj.delete_tables()
        """
        try:
            queries = [
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[Watchdog]') AND type in (N'U')) DROP TABLE [dbo].[Watchdog];"),
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[ServerMap]') AND type in (N'U')) DROP TABLE [dbo].[ServerMap];"),
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[CCSMap]') AND type in (N'U')) DROP TABLE [dbo].[CCSMap];"),
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[Task]') AND type in (N'U')) DROP TABLE [dbo].[Task];"),
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[RackStatus]') AND type in (N'U')) DROP TABLE [dbo].[RackStatus];"),
                text("IF EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID(N'[dbo].[MeasSessionIndex]') AND type in (N'U')) DROP TABLE [dbo].[MeasSessionIndex];"),
            ]

            for query in queries:
                self.mssql_obj.delete_db_table(query)
            self.logging.info("delete_tables successfull")
        except Exception:
            self.logging.error(f"delete_tables failed\n{self.logger.get_slim_error_log()}")

    def insert_csv_to_table(self, csv_path, table_name):
        """
        Write watchdog, task and server map table data

        Args:
            None

        Returns:
            None

        Example:
            >>> init_db_obj = init_db()
            >>> init_db_obj.insert_csv_to_table()
        """
        try:
            self.mssql_obj.write_db_pd(pd.read_csv(csv_path), table_name)
            self.logging.info(f"insert_csv_to_table successfull | {table_name}")
        except Exception:
            self.logging.error(f"insert_csv_to_table failed\n{self.logger.get_slim_error_log()}")


if __name__ == "__main__":
    
    # Initialization settings.
    REBUILD_TABLES = True
    IMPORT_CSV_DATA = True

    try:
        # Initialize database connections.
        init_db_obj = init_db()

        # Create databases if they do not exist.
        init_db_obj.create_database()

        # Rebuild existing tables when enabled.
        if REBUILD_TABLES:
            init_db_obj.delete_tables()

        # Create tables and partition configurations.
        init_db_obj.create_tables()

        # Import initial configuration data.
        if IMPORT_CSV_DATA:
            init_db_obj.insert_csv_to_table(
                csv_path="core\\db\\watchdog.csv",
                table_name="Watchdog"
            )

            init_db_obj.insert_csv_to_table(
                csv_path="core\\db\\servermap.csv",
                table_name="CCSMap"
            )

    except Exception:
        init_db_obj.logging.error(
            f"Database initialization failed\n"
            f"{init_db_obj.logger.get_slim_error_log()}"
        )
        raise
