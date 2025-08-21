using ApiFetcher.Notification;
using Microsoft.VisualBasic;
using Oracle.ManagedDataAccess.Client;
using System;
using System.Collections.Generic;
using System.Data;
using System.DirectoryServices.ActiveDirectory;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
//updated for meghna image backup
namespace ApiFetcher
{
    public class ImageAllTransactionSrartV1
    {
        //manual insert in temp table
        //mail service add

       
        static string _Source = "";
        static string _Destination = "";
        static string _All_plaza_conn = "";
        static string _tableName = "";
        static string _bridgeName = "";
        static int _plaza_Id = 0;

        public async Task Sync(string source, string destination, string MonthlyDestination, string tableName, int plazaId, string bridgeName)
        {
            var emailNotifier = new EmailNotifier();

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

                LogWritter($"[INFO] Destination database connection is valid for {_bridgeName}");

                // Validate source database connection
                if (!IsValidDbConn(_Source))
                {
                    LogWritter($"[ERROR] Invalid source database connection. Synchronization aborted for {_bridgeName}.");
                    emailNotifier.SendEmailAlert($"SERVER PROBLEM IN {_bridgeName}", "CONNECTION LOST. CHECK SERVER");
                    return;
                }

                LogWritter($"[INFO] Source database connection is valid for {_bridgeName}");

                // Step 1: Retrieve the last synchronization time
                string lastSyncTime = GetLastSyncTime();
                if (string.IsNullOrEmpty(lastSyncTime))
                {
                    LogWritter($"[WARNING] No synchronization timestamp found for {_bridgeName}. Skipping synchronization.");
                    return;
                }

                LogWritter($"[INFO] Last synchronization time for {_bridgeName}: {lastSyncTime}");

                // Step 2: Pull data from the source
                DataTable localData = GetDataLocal();
                if (localData.Rows.Count == 0)
                {
                    LogWritter($"[WARNING] No image data found locally for {_bridgeName}");
                    return;
                }

                LogWritter($"[INFO] Found {localData.Rows.Count} records to synchronize for {_bridgeName}");

                // Step 3: Synchronize data
                using (var connection = new OracleConnection(_Destination))
                {
                    await connection.OpenAsync();
                    using (var transaction = connection.BeginTransaction())
                    {
                        try
                        {
                            //InsertDataToMonthlyTable(localData, lastSyncTime);
                            InsertDataTableToDatabase(localData);
                            LogWritter($"[SUCCESS] Successfully inserted into the destination table for {_bridgeName}.");

                          

                            BulkInsert(localData, _tableName); // Insert into the temporary table
                            LogWritter($"[SUCCESS] Successfully inserted records into temporary table for {_bridgeName}: {localData.Rows.Count}.");
                            

                            transaction.Commit();
                            LogWritter($"[SUCCESS][WITH LAST SYNC TIME] Synchronized new records for {_bridgeName}: {localData.Rows.Count}");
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
              //  emailNotifier.SendEmailAlert($"IMAGE SERVICE PROBLEM IN {_bridgeName}", ex.Message);
                LogWritter($"[CRITICAL] Image synchronization failed for {_bridgeName} with error: {ex.Message}");
            }
        }




        private DataTable GetDataLocal()
        {
            OracleConnection connection = new OracleConnection(_Source);
            var dataTable = new DataTable();

            try
            {
                string lastSyncTime = GetLastSyncTime();
                string query = @"
            SELECT
                ID,
                IMAGE_NAME,
                IMAGE_DATA,
                CREATED_AT,
                UPDATED_AT,
                PLAZA_ID
            FROM
                IMAGES";

                if (!string.IsNullOrEmpty(lastSyncTime))
                {
                    query += " WHERE CREATED_AT > TO_TIMESTAMP(:lastSyncTime, :format)";
                    LogWritter($"[INFO] Filtering data with lastSyncTime: {lastSyncTime}");
                }

                connection.Open();

                using (OracleCommand cmd = new OracleCommand(query, connection))
                {
                    if (!string.IsNullOrEmpty(lastSyncTime))
                    {
                        cmd.Parameters.Add(new OracleParameter("lastSyncTime", lastSyncTime));
                        cmd.Parameters.Add(new OracleParameter("format", OracleDbType.Varchar2)).Value = "DD-MON-YY HH.MI.SS.FF9 AM";
                    }

                    using (OracleDataReader reader = cmd.ExecuteReader())
                    {
                        // Add columns to DataTable based on schema
                        for (int i = 0; i < reader.FieldCount; i++)
                        {
                            dataTable.Columns.Add(reader.GetName(i), reader.GetFieldType(i));
                        }

                        // Populate DataTable
                        while (reader.Read())
                        {
                            DataRow dataRow = dataTable.NewRow();
                            for (int i = 0; i < reader.FieldCount; i++)
                            {
                                dataRow[i] = reader[i] ?? DBNull.Value;
                            }
                            dataTable.Rows.Add(dataRow);
                        }
                    }
                }

               // LogWritter($"[INFO] Successfully retrieved {dataTable.Rows.Count} records from source database.");
            }
            catch (Exception ex)
            {
                LogWritter($"[ERROR] Failed to retrieve data from local source: {ex.Message}");
                throw;
            }
            finally
            {
                if (connection.State == ConnectionState.Open)
                    connection.Close();
            }

            return dataTable;
        }



        private void InsertDataToMonthlyTable(DataTable localData, string lastSyncTime)
        {

            string monthAbbreviation = GetMonthAbbreviationFromLastSyncTime(lastSyncTime);

            if (string.IsNullOrEmpty(monthAbbreviation))
            {
                LogWritter($"[ERROR] Invalid month abbreviation in lastSyncTime: {lastSyncTime}");
                return;
            }
            string tableName = $"{monthAbbreviation}_IMG25";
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
                        LogWritter($"[SUCCESS] {rowsInserted} rows inserted into IMAGES table.");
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

        private string GetMonthAbbreviationFromLastSyncTime(string lastSyncTime)
        {
            // Map of month abbreviations
            Dictionary<string, string> monthMap = new Dictionary<string, string>
    {
        { "JAN", "JANUARY" },
        { "FEB", "FEBRUARY" },
        { "MAR", "MARCH" },
        { "APR", "APRIL" },
        { "MAY", "MAY" },
        { "JUN", "JUNE" },
        { "JUL", "JULY" },
        { "AUG", "AUGUST" },
        { "SEP", "SEPTEMBER" },
        { "OCT", "OCTOBER" },
        { "NOV", "NOVEMBER" },
        { "DEC", "DECEMBER" }
    };

            foreach (var month in monthMap.Keys)
            {
                if (lastSyncTime.Contains(month, StringComparison.OrdinalIgnoreCase))
                {
                    return monthMap[month]; // Return the corresponding full month name
                }
            }

            return null; // Return null if no valid month is found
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
                                LogWritter("[INFO] Records found in temporary table for processing.");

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
                        LogWritter($"[SUCCESS] {rowsInserted} rows inserted into IMAGES table.");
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

                        LogWritter($"[INFO] Successfully inserted {rowsInserted}/{dataTable.Rows.Count} records into {tableName}.");
                    }

                    transaction.Commit(); // Commit transaction
                    LogWritter($"[INFO] Bulk insert operation completed successfully for {tableName} under bridge {_bridgeName}.");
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


        private string GetLastSyncTime()
        {
            using (OracleConnection connection = new OracleConnection(_Destination))
            {
                string currentMonthTable = $"{DateTime.Now.ToString("MMMM").ToUpper()}_IMG25"; // Example: MARCH_IMG25
                string sqlQuery = $@"SELECT MAX(CREATED_AT) FROM IMAGES WHERE PLAZA_ID = {_plaza_Id}";
                using (OracleCommand command = new OracleCommand(sqlQuery, connection))
                {
                    try
                    {
                        connection.Open();
                        OracleDataReader reader = command.ExecuteReader();

                        if (reader.Read())
                        {
                            string nextTransId = reader.GetString(0).ToString(); // Assuming CREATED_AT is a DateTime column
                            if (string.IsNullOrEmpty(nextTransId))
                            {
                                nextTransId = "0";  // Handle null or empty case
                            }

                          //  LogWritter($"[INFO] Last synchronization time for Plaza {_plaza_Id}: {nextTransId}");
                            return nextTransId;
                        }
                        else
                        {
                            LogWritter($"[WARNING] No data found in the IMAGES table for Plaza {_plaza_Id}. Returning null.");
                            return null;
                        }

                        reader.Close();
                    }
                    catch (Exception ex)
                    {
                        LogWritter($"[ERROR] An error occurred while retrieving last synchronization time for Plaza {_plaza_Id}: {ex.Message}");
                        throw;
                    }
                    finally
                    {
                        connection.Close();
                    }
                }
            }
        }

    }
}
