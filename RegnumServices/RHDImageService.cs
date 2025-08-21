using ApiFetcher;
using Entities.Models;
using ServiceManager;

namespace RegnumServices
{
    public class RHDImageService : BackgroundService
    {
        private readonly ILogger<RegWorkServ> _logger;


        public RHDImageService(ILogger<RegWorkServ> logger)
        {
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    ConfigSettings settingss = new ConfigSettings();
                    string RHDSource = settingss.configSetting("RHDSource");
                    string RHDDestination = settingss.configSetting("RHDDestination");
                    string MonthlyDestination = settingss.configSetting("MonthlyDestination");

                    //////////////////////// Plaza_trans_id///////////////////////////
                    string tableName = settingss.Plaza_Table_Setting("Table_Name");
                    string Bridge_Name = settingss.Plaza_Table_Setting("Bridge_Name");
                    int plazaId = Convert.ToInt32(settingss.Plaza_Table_Setting("Plaza_id"));

                    ImageAllTransactionV1 imageAll = new ImageAllTransactionV1();
                    imageAll.Sync(RHDSource, RHDDestination,MonthlyDestination, tableName, plazaId, Bridge_Name);
                  //  imagealltransaction transidall = new imagealltransaction();
                  //  transidall.sync(rhdsource, rhddestination, tablename, plazaid, bridge_name);


                    //  ImagesMigration altran = new ImagesMigration();
                    //  await altran.Sync(RHDSource, RHDDestination);


                    _logger.LogInformation("Service Started");
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, ex.Message);
                    throw;
                }
                ConfigSettings settings = new ConfigSettings();
                int InterValsofTime = Convert.ToInt32(settings.TimersSetting("Intervals"));
                //_logger.LogInformation("Service executed");
                await Task.Delay(1000 * InterValsofTime, stoppingToken);
            }
        }
        public override Task StartAsync(CancellationToken cancellationToken)
        {
            try
            {
                ConfigSettings settingss = new ConfigSettings();
                string RHDSource = settingss.configSetting("RHDSource");
                string RHDDestination = settingss.configSetting("RHDDestination");
                string MonthlyDestination = settingss.configSetting("MonthlyDestination");

                //////////////////////// Plaza_trans_id///////////////////////////
                string tableName = settingss.Plaza_Table_Setting("Table_Name");
                string Bridge_Name = settingss.Plaza_Table_Setting("Bridge_Name");
                int plazaId = Convert.ToInt32(settingss.Plaza_Table_Setting("Plaza_id"));


                ImageAllTransactionSrartV1 transIdAll1 = new ImageAllTransactionSrartV1();
                transIdAll1.Sync(RHDSource, RHDDestination,MonthlyDestination, tableName, plazaId, Bridge_Name);

            }
            catch (Exception ex)
            {
                // Log the exception or handle it accordingly
                throw;
            }

            return base.StartAsync(cancellationToken);
        }
        public override Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Service stopped");
            return base.StopAsync(cancellationToken);
        }


    }
}
