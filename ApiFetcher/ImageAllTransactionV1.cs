using ApiFetcher.Notification;
using Oracle.ManagedDataAccess.Client;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace ApiFetcher
{
    public class ImageAllTransactionV1
    {
        static string _Source = "";
        static string _Destination = "";
        static string _All_plaza_conn = "";
        static string _tableName = "";
        static string _bridgeName = "";
        static int _plaza_Id = 0;
        static int _notify_flag = 1;

        public async Task Sync(string source, string destination, string MonthlyDestination, string tableName, int plazaId, string bridgeName)
        {



            var emailNotifier = new EmailNotifier();
            // Assign class-level variables
            _Source = source;
            _Destination = destination;
            _All_plaza_conn = MonthlyDestination;
            _tableName = tableName;
            _plaza_Id = plazaId;
            _bridgeName = bridgeName;

         

      

            try
            {
                LogWritter($"[INFO] Starting image synchronization for bridge: {_bridgeName}");

                // Validate destination database connection
                if (!IsValidDbConn(_Destination))
                {
                    LogWritter($"[ERROR] Invalid destination database connection. Synchronization aborted for {_bridgeName}.");
                    return;
                }

                

                // Validate source database connection
                if (!IsValidDbConn(_Source))
                {
                    LogWritter($"[ERROR] Invalid source database connection. Synchronization aborted for {_bridgeName}.");
                    emailNotifier.SendEmailAlert($"SERVER PROBLEM IN {_bridgeName}", "CONNECTION LOST. CHECK SERVER");
                    return;
                }

               



                // Check the last synchronization ID
                int lastSyncId = Convert.ToInt32(GetLastSyncID());
                if (lastSyncId <= 0)
                {
                    LogWritter($"[WARNING] No valid last synchronization ID found for {_bridgeName}. Skipping synchronization.");
                    return;
                }
             


                // Step 1: Retrieve data from the source
                var sourceData = GetDataLocal();
                LogWritter($"[INFO] Found {sourceData.Rows.Count} records to synchronize for {_bridgeName}");

                // Step 3: Synchronize data
                using (var connection = new OracleConnection(_Destination))
                {
                    await connection.OpenAsync();
                    using (var transaction = connection.BeginTransaction())
                    {
                        try
                        {
                            InsertDataTableToDatabase(sourceData);
                            //   LogWritter($"[SUCCESS] Successfully inserted into the destination table for {_bridgeName}.");

                            //var firstRowCreatedAt = sourceData.Rows[0]["CREATED_AT"];
                            //if (firstRowCreatedAt != DBNull.Value && DateTime.TryParse(firstRowCreatedAt.ToString(), out DateTime createdAt))
                            //{
                            //    int month = createdAt.Month;

                            //    InsertDataToMonthlyTable(sourceData, month);
                            //}
                            //else
                            //{
                            //    LogWritter("[ERROR] CREATED_AT column contains invalid or null data.");
                            //    throw new Exception("Invalid CREATED_AT value in the data.");
                            //}


                            BulkInsert(sourceData, _tableName); // Insert into the temporary table
                            LogWritter($"[SUCCESS] Successfully inserted records into temporary table for {_bridgeName}: {sourceData.Rows.Count}.");

                            transaction.Commit();
                            LogWritter($"[SUCCESS][WITH LAST SYNC ID] Synchronized new records for {_bridgeName}: {sourceData.Rows.Count}");
                        }
                        catch (Exception ex)
                        {
                            transaction.Rollback();
                            LogWritter($"[ERROR] Transaction rolled back due to an error: {ex.Message}");
                            throw; // Re-throw exception for further handling
                        }
                    }
                }
               
            }
            catch (Exception ex)
            {
               
                LogWritter($"[CRITICAL] Image synchronization failed for {_bridgeName} with error: {ex.Message}");
               //if (_notify_flag == 1)
               // {
               //     emailNotifier.SendEmailAlert($@"IMAGE SERVICE PROBLEM IN {_bridgeName}", ex.Message);
               //     _notify_flag = 0;
               // }
               
            }
        }


        private DataTable GetDataLocal()
        {
            OracleConnection connection = new OracleConnection(_Source);
            try
            {
               
                var lastSyncID = Convert.ToInt32(GetLastSyncID());
  
                string query = $@"SELECT
                            ID,
                            IMAGE_NAME,
                            IMAGE_DATA,
                            CREATED_AT,
                            UPDATED_AT,
                            PLAZA_ID
                          FROM
                            IMAGES";

                // If lastSyncID is greater than 0, add filter to the query
                if (lastSyncID > 0)
                {
                    query += $" WHERE ID > :lastSyncID";
                    LogWritter($"[INFO] Adding filter: Syncing records with ID > {lastSyncID}");
                }

         
                connection.Open();

                using (OracleCommand cmd = new OracleCommand(query, connection))
                {
                    if (lastSyncID > 0)
                    {
                        cmd.Parameters.Add(new OracleParameter("lastSyncID", lastSyncID));
                    }

                  
                    using (OracleDataReader reader = cmd.ExecuteReader())
                    {
                        var dataTable = new DataTable();
                        dataTable.Load(reader);
                       // LogWritter($"[INFO] Retrieved {dataTable.Rows.Count} rows from the database.");
                        return dataTable;
                    }
                }

            }
            catch (Exception ex)
            {
                LogWritter($"[ERROR] Error while fetching data: {ex.Message}");
                throw;
            }
            finally
            {
                
                if (connection.State == ConnectionState.Open)
                {
                    connection.Close();
                  //  LogWritter("[INFO] Database connection closed in finally block.");
                }
            }
        }



        private void InsertDataToMonthlyTable(DataTable localData, int month)
        {

            string monthName = GetMonthName(month);
            if (string.IsNullOrEmpty(monthName))
            {
                LogWritter("[ERROR] Invalid month number provided.");
                throw new Exception("Invalid month number.");
            }


            string tableName = $"{monthName}_IMG25";

            using (OracleConnection connection = new OracleConnection(_All_plaza_conn))
            {
                try
                {
                    connection.Open();
                    //  LogWritter("[INFO] Database connection opened.");

                    int rowsInserted = 0;
                    foreach (DataRow row in localData.Rows)
                    {
                        string query = $@"INSERT INTO {tableName} (IMAGE_NAME, IMAGE_DATA, CREATED_AT, UPDATED_AT, PLAZA_ID) 
                                 VALUES (:IMAGE_NAME, :IMAGE_DATA, :CREATED_AT, :UPDATED_AT, :PLAZA_ID)";

                        using (OracleCommand cmd = new OracleCommand(query, connection))
                        {
                            cmd.Parameters.Add(":IMAGE_NAME", OracleDbType.Varchar2).Value = row["IMAGE_NAME"] == DBNull.Value ? DBNull.Value : row["IMAGE_NAME"].ToString();
                            byte[] imageData = row["IMAGE_DATA"] != DBNull.Value ? (byte[])row["IMAGE_DATA"] : new byte[0];
                            cmd.Parameters.Add(":IMAGE_DATA", OracleDbType.Blob).Value = imageData;
                            cmd.Parameters.Add(":CREATED_AT", OracleDbType.TimeStamp).Value = row["CREATED_AT"] == DBNull.Value ? DBNull.Value : Convert.ToDateTime(row["CREATED_AT"]);
                            cmd.Parameters.Add(":UPDATED_AT", OracleDbType.TimeStamp).Value = row["UPDATED_AT"] == DBNull.Value ? DBNull.Value : Convert.ToDateTime(row["UPDATED_AT"]);
                            cmd.Parameters.Add(":PLAZA_ID", OracleDbType.Int32).Value = row["PLAZA_ID"] == DBNull.Value ? DBNull.Value : Convert.ToInt32(row["PLAZA_ID"]);

                            // Execute the command and check if any rows were inserted
                            rowsInserted += cmd.ExecuteNonQuery();
                        }
                    }

                    // Log the outcome
                    if (rowsInserted > 0)
                    {
                       // LogWritter($"[SUCCESS] {rowsInserted} rows inserted into destination IMAGES table.");
                        UpdateTempTable();
                    }
                    else
                    {
                        LogWritter("[INFO] No rows inserted. Check the data table.");
                    }
                    //LOG FOR SUCCESSFUL INSERTION
                    LogWritter($"[SUCCESS] {rowsInserted} rows inserted into destination IMAGES table for {monthName}.");

                }
                catch (Exception ex)
                {
                    LogWritter($"[ERROR] Error inserting data into IMAGES table: {ex.Message}");
                    throw; // Rethrow the exception after logging it
                }
                finally
                {
                    connection.Close();
                    // LogWritter("[INFO] Database connection closed.");
                }
            }
        }

        private string GetMonthName(int month)
        {
            return month switch
            {
                1 => "JANUARY",
                2 => "FEBRUARY",
                3 => "MARCH",
                4 => "APRIL",
                5 => "MAY",
                6 => "JUNE",
                7 => "JULY",
                8 => "AUGUST",
                9 => "SEPTEMBER",
                10 => "OCTOBER",
                11 => "NOVEMBER",
                12 => "DECEMBER",
                _ => string.Empty // Return empty string for invalid month numbers to avoid null reference
            };
        }




        private DataTable ProcessTempDataBehHicleRegGet()
        {
            var dataTable = new DataTable();

            try
            {
                string query = $@"
            SELECT
                IT.ID,
                IT.IMAGE_NAME,
                IT.IMAGE_DATA,
                IT.CREATED_AT,
                IT.UPDATED_AT,
                IT.PLAZA_ID
            FROM
                {_tableName} IT
            WHERE
                IT.IS_INSERTED IS NULL OR IT.IS_INSERTED = 0";

                using (OracleConnection connection = new OracleConnection(_Destination))
                {
                    connection.Open();
                    // LogWritter("[INFO] Connection to destination database opened successfully.");

                    using (OracleCommand cmd = new OracleCommand(query, connection))
                    {
                        using (OracleDataReader reader = cmd.ExecuteReader())
                        {
                            if (reader.HasRows)
                            {
                               // LogWritter("[INFO] Records found in temporary table for processing.");

                                // Add columns to DataTable based on reader's schema
                                for (int i = 0; i < reader.FieldCount; i++)
                                {
                                    dataTable.Columns.Add(reader.GetName(i), reader.GetFieldType(i));
                                }

                                // Read data and populate the DataTable
                                while (reader.Read())
                                {
                                    DataRow dataRow = dataTable.NewRow();
                                    for (int i = 0; i < reader.FieldCount; i++)
                                    {
                                        dataRow[i] = reader.IsDBNull(i) ? DBNull.Value : reader[i];
                                    }
                                    dataTable.Rows.Add(dataRow);
                                }
                                //  LogWritter($"[INFO] Processed {dataTable.Rows.Count} records from temporary table.");
                            }
                            else
                            {
                                LogWritter("[WARNING] No records found in the temporary table for processing.");
                            }
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                LogWritter($"[ERROR] An error occurred while processing temporary data: {ex.Message}");
                throw;
            }

            return dataTable;
        }

        public void InsertDataTableToDatabase(DataTable dataTable)
        {
            using (OracleConnection connection = new OracleConnection(_Destination))
            {
                try
                {
                    connection.Open();
                    //  LogWritter("[INFO] Database connection opened.");

                    int rowsInserted = 0;
                    foreach (DataRow row in dataTable.Rows)
                    {
                        string query = @"INSERT INTO IMAGES (IMAGE_NAME, IMAGE_DATA, CREATED_AT, UPDATED_AT, PLAZA_ID) 
                                 VALUES (:IMAGE_NAME, :IMAGE_DATA, :CREATED_AT, :UPDATED_AT, :PLAZA_ID)";

                        using (OracleCommand cmd = new OracleCommand(query, connection))
                        {
                            cmd.Parameters.Add(":IMAGE_NAME", OracleDbType.Varchar2).Value = row["IMAGE_NAME"] == DBNull.Value ? DBNull.Value : row["IMAGE_NAME"].ToString();
                            byte[] imageData = row["IMAGE_DATA"] != DBNull.Value ? (byte[])row["IMAGE_DATA"] : new byte[0];
                            cmd.Parameters.Add(":IMAGE_DATA", OracleDbType.Blob).Value = imageData;
                            cmd.Parameters.Add(":CREATED_AT", OracleDbType.TimeStamp).Value = row["CREATED_AT"] == DBNull.Value ? DBNull.Value : Convert.ToDateTime(row["CREATED_AT"]);
                            cmd.Parameters.Add(":UPDATED_AT", OracleDbType.TimeStamp).Value = row["UPDATED_AT"] == DBNull.Value ? DBNull.Value : Convert.ToDateTime(row["UPDATED_AT"]);
                            cmd.Parameters.Add(":PLAZA_ID", OracleDbType.Int32).Value = row["PLAZA_ID"] == DBNull.Value ? DBNull.Value : Convert.ToInt32(row["PLAZA_ID"]);

                            // Execute the command and check if any rows were inserted
                            rowsInserted += cmd.ExecuteNonQuery();
                        }
                    }

                    // Log the outcome
                    if (rowsInserted > 0)
                    {
                        LogWritter($"[SUCCESS] {rowsInserted} rows inserted into destination IMAGES table.");
                        UpdateTempTable();
                    }
                    else
                    {
                        LogWritter("[INFO] No rows inserted. Check the data table.");
                    }
                }
                catch (Exception ex)
                {
                    LogWritter($"[ERROR] Error inserting data into IMAGES table: {ex.Message}");
                    throw; // Rethrow the exception after logging it
                }
                finally
                {
                    connection.Close();
                    // LogWritter("[INFO] Database connection closed.");
                }
            }
        }

        private void UpdateTempTable()
        {
            var connection = new OracleConnection(_Destination);
            try
            {
                LogWritter(string.Format("[INFO] Updating temp table after insertion into {0}", _tableName));


                connection.Open();
                var comm = new OracleCommand();
                comm.Connection = connection;
                comm.CommandText = $@"UPDATE {_tableName} SET IS_INSERTED=1";
                comm.CommandType = CommandType.Text;
                comm.ExecuteNonQuery();

            }
            catch (Exception ex)
            {
                throw;

            }
            finally
            {
                connection.Close();
            }
        }

        public void BulkInsert(DataTable dataTable, string tableName)
        {
            if (dataTable == null || dataTable.Rows.Count == 0)
            {
                LogWritter($"[WARNING] No data found for table {tableName} under bridge {_bridgeName}. Skipping bulk insert.");
                return;
            }

            using (var connection = new OracleConnection(_Destination))
            {
                OracleTransaction transaction = null;

                try
                {
                    LogWritter($"[INFO] Starting bulk insert for table {tableName}. Total Records: {dataTable.Rows.Count} for bridge {_bridgeName}.");

                    connection.Open();
                    transaction = connection.BeginTransaction(); // Begin transaction

                    // Delete existing data from the table
                    using (var deleteCommand = new OracleCommand($"DELETE FROM {tableName}", connection))
                    {
                        deleteCommand.Transaction = transaction; // Assign the transaction to the command
                        deleteCommand.CommandType = CommandType.Text;
                        deleteCommand.CommandTimeout = 300; // 5 minutes timeout
                        deleteCommand.ExecuteNonQuery();
                        LogWritter($"[INFO] Existing records deleted from {tableName}.");
                    }

                    // Insert each row manually
                    string insertQuery = $@"
    INSERT INTO {tableName} 
    (
        IMAGE_NAME, IMAGE_DATA, CREATED_AT, UPDATED_AT, PLAZA_ID, SOURCE_ID
    ) 
    VALUES 
    (
        :IMAGE_NAME, :IMAGE_DATA, :CREATED_AT, :UPDATED_AT, :PLAZA_ID, :ID
    )";

                    using (var insertCommand = new OracleCommand(insertQuery, connection))
                    {
                        insertCommand.Transaction = transaction; // Assign the transaction to the insert command
                        insertCommand.CommandType = CommandType.Text;
                        insertCommand.CommandTimeout = 300; // 5 minutes timeout

                        // Add parameters to the command (reuse across rows)
                        insertCommand.Parameters.Add(":IMAGE_NAME", OracleDbType.Varchar2);
                        insertCommand.Parameters.Add(":IMAGE_DATA", OracleDbType.Blob);
                        insertCommand.Parameters.Add(":CREATED_AT", OracleDbType.TimeStamp);
                        insertCommand.Parameters.Add(":UPDATED_AT", OracleDbType.TimeStamp);
                        insertCommand.Parameters.Add(":PLAZA_ID", OracleDbType.Int32);
                        insertCommand.Parameters.Add(":ID", OracleDbType.Int32); // Parameter mapped to `ID`

                        int rowsInserted = 0;

                        foreach (DataRow row in dataTable.Rows)
                        {
                            // Set parameter values for the current row
                            insertCommand.Parameters[":IMAGE_NAME"].Value = row["IMAGE_NAME"] ?? DBNull.Value;
                            insertCommand.Parameters[":IMAGE_DATA"].Value = row["IMAGE_DATA"] ?? DBNull.Value;
                            insertCommand.Parameters[":CREATED_AT"].Value = row["CREATED_AT"] == DBNull.Value
                                ? DBNull.Value
                                : Convert.ToDateTime(row["CREATED_AT"]);
                            insertCommand.Parameters[":UPDATED_AT"].Value = row["UPDATED_AT"] == DBNull.Value
                                ? DBNull.Value
                                : Convert.ToDateTime(row["UPDATED_AT"]);
                            insertCommand.Parameters[":PLAZA_ID"].Value = row["PLAZA_ID"] == DBNull.Value
                                ? DBNull.Value
                                : Convert.ToInt32(row["PLAZA_ID"]);
                            insertCommand.Parameters[":ID"].Value = row["ID"] == DBNull.Value
                                ? DBNull.Value
                                : Convert.ToInt32(row["ID"]);

                            // Execute the insert command
                            rowsInserted += insertCommand.ExecuteNonQuery();

                            // Optional: Clear parameter values for the next iteration
                            foreach (OracleParameter parameter in insertCommand.Parameters)
                            {
                                parameter.Value = DBNull.Value;
                            }
                        }

                      //  LogWritter($"[INFO] Successfully inserted {rowsInserted}/{dataTable.Rows.Count} records into {tableName}.");
                    }

                    transaction.Commit(); // Commit transaction
                  //  LogWritter($"[INFO] Bulk insert operation completed successfully for {tableName} under bridge {_bridgeName}.");
                }
                catch (OracleException ex)
                {
                    transaction?.Rollback(); // Rollback transaction in case of error
                    LogWritter($"[ERROR] Oracle error during bulk insert for {tableName}: {ex.Message}");
                    throw;
                }
                catch (Exception ex)
                {
                    transaction?.Rollback(); // Rollback transaction in case of error
                    LogWritter($"[ERROR] General error during bulk insert for {tableName}: {ex.Message}");
                    throw;
                }
                finally
                {
                    if (connection.State == ConnectionState.Open)
                        connection.Close();
                }
            }
        }



        public void LogWritter(string message)
        {
            try
            {
                // Base directory for logs
                string appPath = @"D:\ImageMigrationLog";

                // Construct year-based directory
                string yearDirectory = Path.Combine(appPath, "Log" + DateTime.Now.Year);

                // Construct date-based subdirectory
                string dateDirectory = Path.Combine(yearDirectory, DateTime.Now.ToString("yyyy_MM_dd"));

                // Ensure directories exist
                if (!Directory.Exists(dateDirectory))
                {
                    Directory.CreateDirectory(dateDirectory);
                }

                // Construct log file name
                string filename = $"{_bridgeName}_Transactions_{DateTime.Now:yyyy_MM_dd}.log";
                string filePath = Path.Combine(dateDirectory, filename);

                // Append log message with timestamp
                string logMessage = $"{DateTime.Now:dd HH:mm:ss.fff}\t{message}{Environment.NewLine}";
                File.AppendAllText(filePath, logMessage);
            }
            catch (Exception ex)
            {
                // Optional: Handle logging failure (e.g., write to a fallback location)
                Console.WriteLine($"Failed to write log: {ex.Message}");
            }
        }


        private bool IsValidDbConn(string tableName)
        {
            OracleConnection conn = new OracleConnection(_Destination); // Assuming _Destination is the connection string or source
            try
            {
                conn.Open();
                conn.Close();
                //  LogWritter($"[INFO] Connection is valid for table {tableName}.");
                return true;
            }
            catch (OracleException ex)
            {
                conn.Close();
                LogWritter($"[ERROR] OracleException occurred while validating connection for table {tableName}: {ex.Message}");
                throw;
            }
            catch (Exception ex)
            {
                conn.Close();
                LogWritter($"[ERROR] General error occurred while validating connection for table {tableName}: {ex.Message}");
                throw;
            }
        }

        private string GetLastSyncID()
        {
            using (OracleConnection connection = new OracleConnection(_Destination))
            {
                string sqlQuery = $@"
            SELECT MAX(COALESCE(SOURCE_ID, 0)) AS IMAGES 
            FROM {_tableName} 
            WHERE PLAZA_ID = :plazaId";

                using (OracleCommand command = new OracleCommand(sqlQuery, connection))
                {
                    // Add parameter to avoid SQL injection
                    command.Parameters.Add(new OracleParameter("plazaId", _plaza_Id));

                    try
                    {
                        connection.Open();

                        object result = command.ExecuteScalar(); //instead of ExecuteReader
                        string lastSyncID = result == DBNull.Value ? "0" : result.ToString();

                        return lastSyncID;
                    }
                    catch (Exception ex)
                    {
                        LogWritter($"[ERROR] Error while retrieving last sync ID: {ex.Message}");
                        throw;
                    }
                }
            }
        }


    }
}
