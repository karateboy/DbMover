// See https://aka.ms/new-console-template for more information
using DbMover;
using Serilog;
using System.Data.SqlClient;
using System.Diagnostics.CodeAnalysis;

var cliArgs = Environment.GetCommandLineArgs();
Console.WriteLine($"Args = {string.Join(",", cliArgs)}");
SqlConnectionStringBuilder localBuilder = new SqlConnectionStringBuilder(@"Server=localhost;Database=yt_cpms;Integrated Security=True;TrustServerCertificate=true;");
//setup local DB
Console.WriteLine(localBuilder.ConnectionString);
//setup remove DB
SqlConnectionStringBuilder remoteBuilder = new SqlConnectionStringBuilder(@"Server=localhost;Database=PCMS_3FJS005;Integrated Security=True;TrustServerCertificate=true;");

Console.WriteLine(remoteBuilder.ConnectionString);

Log.Logger = new LoggerConfiguration()
                .MinimumLevel.Information()                
                .WriteTo.Console()
                .WriteTo.File(".\\log\\DbMover.log", rollingInterval: RollingInterval.Day)
                .CreateLogger();

Console.WriteLine("Start grab exhibition db");
var dbTask = new DbTask(localBuilder.ConnectionString, remoteBuilder.ConnectionString);

await dbTask.GrabRemoteDbAt(DateTime.Now.AddDays(-1));
Log.Information("Move remote DB complete");
