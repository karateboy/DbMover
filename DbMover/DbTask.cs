using Serilog;
using System;
using System.Collections.Generic;
using System.Data.SqlClient;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace DbMover;

internal class DbTask
{
    private readonly string localConnectionStr;
    private readonly string remoteConnectionStr;

    public DbTask(string local, string remote)
    {
        localConnectionStr = local;
        remoteConnectionStr = remote;
    }

    private record UploadMonitorType(string MonitorType, string fmt, string equip);

    private static readonly List<UploadMonitorType> UploadList = new()
    {
        
        new UploadMonitorType("BurnerTemp", "9F4", "E501"),
        new UploadMonitorType("OpTemp", "9F3", "E501"),

        new UploadMonitorType("SecondTemp", "9F4", "E502"),
        new UploadMonitorType("EmExit", "9A1", "E502"),

        new UploadMonitorType("BFTemp", "9E4", "A501"),
        new UploadMonitorType("BFPressDiff", "9D1", "A501"),
        new UploadMonitorType("BFWeightMod", "9O1", "A501"),

        new UploadMonitorType("WashFlow", "9E8", "A502"),
        new UploadMonitorType("PH", "9E7", "A502"),
        new UploadMonitorType("WaterQuantity", "9W1", "A502"),
        new UploadMonitorType("WashTowerPressDiff", "9D1", "A502"),

        new UploadMonitorType("E37", "E37", "P501"),
        new UploadMonitorType("E36", "936", "P501"),
        new UploadMonitorType("F48", "F48", "P501"),
        new UploadMonitorType("BlowerSpeed", "9R1", "P501"),
        new UploadMonitorType("WindVolume", "948", "P501"),
        new UploadMonitorType("A24", "937", "P501"),
        new UploadMonitorType("A26", "A26", "P501"),
    };

    public readonly Dictionary<string, Dictionary<string, string>> EquipNoFmtToMonitorTypeMap = new Dictionary<string, Dictionary<string, string>>();

    void InitEquipNoFmtToMonitorTypeMap()
    {
        foreach (var upload in UploadList)
        {
            if (!EquipNoFmtToMonitorTypeMap.ContainsKey(upload.equip))
                EquipNoFmtToMonitorTypeMap[upload.equip] = new Dictionary<string, string>();
            EquipNoFmtToMonitorTypeMap[upload.equip][upload.fmt] = upload.MonitorType;
        }
    }

    async Task<List<(DateTime, List<(string, double)>)>> GetRecords(DateTime start, DateTime end)
    {
        string queryStr = @"SELECT 
      [MTime]
      ,[EquipNo]
      ,[Item]
      ,[Value]
      ,[Status]
      ,[UpdTime]
        FROM [PCMS_3FJS005].[dbo].[Data_Raw]
        Where MTime = @time and EquipNo in ('A501', 'A502', 'E501', 'E502', 'P501')
";
        List<(DateTime, List<(string, double)>)> records = new List<(DateTime, List<(string, double)>)>();
        var time = start;
        while (time < end)
        {
            await using (SqlConnection connection = new SqlConnection(remoteConnectionStr))
            {
            
                SqlCommand command = new SqlCommand(queryStr, connection);
                command.Parameters.AddWithValue("time", time);
                command.Connection.Open();

                var reader = await command.ExecuteReaderAsync();
                List<(string, double)> mtValues = new List<(string, double)>();
                while (reader.Read())
                {
                    DateTime dt = (DateTime)reader["MTime"];
                    string equip = (string)reader["EquipNo"];
                    string fmt = (string)reader["Item"];
                    double value = (double)reader["Value"];
                    if (EquipNoFmtToMonitorTypeMap.TryGetValue(equip, out var fmtToMonitorTypeMap) &&
                        fmtToMonitorTypeMap.TryGetValue(fmt, out var monitorType))
                    {
                        mtValues.Add((monitorType, value));
                    }
                }
                await reader.CloseAsync();
                if(mtValues.Count > 0)
                    records.Add((time, mtValues));
            }
            time = time.AddMinutes(1);
        }
        
        return records;
    }

    
    async Task<int> UpsertRawRecord((DateTime, List<(string, double)>) record)
    {
        string queryStr = @"
INSERT INTO [dbo].[RawData]
           ([PipeId]
           ,[CreateDate]
           ,[UpdateDate]
           ,[Water]
           ,[F48]
           ,[F48_st]
           ,[F48_baf]
           ,[A26]
           ,[A26_st]
           ,[A26_baf]
           ,[A24]
           ,[A24_st]
           ,[A24_baf]
           ,[SecondTemp]
           ,[SecondTemp_st]
           ,[SecondTemp_baf]
           ,[BFTemp]
           ,[BFTemp_st]
           ,[BFTemp_baf]
           ,[BFPressDiff]
           ,[BFPressDiff_st]
           ,[BFPressDiff_baf]
           ,[BFWeightMod]
           ,[BFWeightMod_st]
           ,[BFWeightMod_baf]
           ,[WashFlow]
           ,[WashFlow_st]
           ,[WashFlow_baf]
           ,[PH]
           ,[PH_st]
           ,[PH_baf]
           ,[WaterQuantity]
           ,[WaterQuantity_st]
           ,[WaterQuantity_baf]
           ,[BlowerSpeed]
           ,[BlowerSpeed_st]
           ,[BlowerSpeed_baf]
           ,[OpTemp]
           ,[OpTemp_st]
           ,[OpTemp_baf]
           ,[BurnerTemp]
           ,[BurnerTemp_st]
           ,[BurnerTemp_baf]
           ,[EmExit]
           ,[EmExit_st]
           ,[EmExit_baf]
           ,[WashTowerPressDiff]
           ,[WashTowerPressDiff_st]
           ,[WashTowerPressDiff_baf]
           ,[E37]
           ,[E37_st]
           ,[E37_baf]
           ,[WindVolume]
           ,[WindVolume_st]
           ,[WindVolume_baf])
     VALUES
           (1
           ,@time
           ,@time
           ,11           
           ,@E36
           ,@status
           ,1
           ,@F48
           ,@status
           ,1
           ,@A26
           ,@status
           ,1
           ,@A24
           ,@status
           ,1
           ,@SecondTemp
           ,@status
           ,1
           ,@BFTemp
           ,@status
           ,1
           ,@BFPressDiff
           ,@status
           ,1
           ,@BFWeightMod
           ,@status
           ,1
           ,@WashFlow
           ,@status
           ,1
           ,@PH
           ,@status
           ,1
           ,@WaterQuantity
           ,@status
           ,1
           ,@BlowerSpeed
           ,@status
           ,1
           ,@OpTemp
           ,@status
           ,1
           ,@BurnerTemp
           ,@status
           ,1
           ,@WashTowerPressDiff
           ,@status
           ,1
           ,@E37
           ,@status
           ,1
           ,@WindVolume
           ,@status
           ,1)";

        await using (SqlConnection connection = new SqlConnection(localConnectionStr))
        {
            SqlCommand command = new SqlCommand(queryStr, connection);
            command.Parameters.AddWithValue("status", "10");
            command.Parameters.AddWithValue("time", record.Item1);
            foreach (var mtValue in record.Item2)
            {
                command.Parameters.AddWithValue(mtValue.Item1, mtValue.Item2);
            }
            command.Connection.Open();
            return await command.ExecuteNonQueryAsync();
        }
    }

    public async Task GrabRemoteDbAt(DateTime now)
    {
        try
        {
            InitEquipNoFmtToMonitorTypeMap();

            DateTime start = new DateTime(2025, 1, 14, 5, 11, 0);
            DateTime end = new DateTime(2025, 1, 14, 7, 58, 0);
            var records = await GetRecords(start, end);
            Log.Information("Total records: {0} ", records.Count);

            foreach (var record in records)
            {
                Log.Information("Time: {0}, records: {1}", record.Item1, record.Item2.Count);
                
                await UpsertRawRecord(record);
            }
            
            Log.Information($"Upsert complete");
            
        }
        catch (Exception ex)
        {
            Log.Error(ex, "failed");
        }

        return;
    }

    public BackgroundTask.BackgroundTaskGenerateDelegate MoveDbTaskGenerator()
    {
        return () => GrabRemoteDbAt(DateTime.Now.AddDays(-1));
    }
}