using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;
using Servidor.Data;
using Servidor.Services;

namespace Servidor.Web
{
    /// <summary>
    /// Servidor HTTP simples (porta 8080) que serve o dashboard web
    /// e expõe uma API JSON para o frontend consultar/acionar análises.
    /// </summary>
    public class WebServer
    {
        private readonly HttpListener _listener;
        private readonly ServerDbContext _db;
        private readonly SemaphoreSlim _dbLock;
        private readonly RpcAnalysisClient _rpc;
        private readonly int _port;

        public WebServer(ServerDbContext db, SemaphoreSlim dbLock, RpcAnalysisClient rpc, int port = 8080)
        {
            _db     = db;
            _dbLock = dbLock;
            _rpc    = rpc;
            _port   = port;
            _listener = new HttpListener();
            _listener.Prefixes.Add($"http://localhost:{port}/");
        }

        public void Start()
        {
            _listener.Start();
            Console.WriteLine($"[WEB] Dashboard disponivel em http://localhost:{_port}/");
            Task.Run(ListenLoop);
        }

        private async Task ListenLoop()
        {
            while (_listener.IsListening)
            {
                try
                {
                    var ctx = await _listener.GetContextAsync();
                    _ = Task.Run(() => HandleRequest(ctx));
                }
                catch { /* listener fechado */ }
            }
        }

        private async Task HandleRequest(HttpListenerContext ctx)
        {
            var req  = ctx.Request;
            var resp = ctx.Response;
            resp.Headers.Add("Access-Control-Allow-Origin", "*");
            resp.Headers.Add("Content-Security-Policy", "default-src 'self' 'unsafe-inline' 'unsafe-eval' https://cdnjs.cloudflare.com; img-src 'self' data:");

            try
            {
                string path = req.Url?.AbsolutePath ?? "/";

                if (path == "/" || path == "/index.html")
                {
                    await ServeHtml(resp);
                }
                else if (path == "/api/sensors" && req.HttpMethod == "GET")
                {
                    await ServeJson(resp, await GetSensorsAsync());
                }
                else if (path == "/api/readings" && req.HttpMethod == "GET")
                {
                    string? sid   = req.QueryString["sensorId"];
                    string? type  = req.QueryString["type"];
                    int hours     = int.TryParse(req.QueryString["hours"], out int h) ? h : 1;
                    await ServeJson(resp, await GetReadingsAsync(sid, type, hours));
                }
                else if (path == "/api/stats" && req.HttpMethod == "GET")
                {
                    await ServeJson(resp, await GetStatsAsync());
                }
                else if (path == "/api/analyses" && req.HttpMethod == "GET")
                {
                    await ServeJson(resp, await GetAnalysesAsync());
                }
                else if (path == "/api/analyze" && req.HttpMethod == "POST")
                {
                    using var sr = new StreamReader(req.InputStream);
                    string body  = await sr.ReadToEndAsync();
                    await ServeJson(resp, await TriggerAnalysisAsync(body));
                }
                else if (path == "/api/risk" && req.HttpMethod == "POST")
                {
                    using var sr = new StreamReader(req.InputStream);
                    string body  = await sr.ReadToEndAsync();
                    await ServeJson(resp, await TriggerRiskAsync(body));
                }
                else
                {
                    resp.StatusCode = 404;
                    byte[] buf = Encoding.UTF8.GetBytes("{\"error\":\"not found\"}");
                    resp.ContentType = "application/json";
                    resp.ContentLength64 = buf.Length;
                    await resp.OutputStream.WriteAsync(buf);
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[WEB ERROR] {ex.Message}");
                resp.StatusCode = 500;
            }
            finally
            {
                resp.Close();
            }
        }

        // ── API handlers ──────────────────────────────────────────────────────

        private async Task<object> GetSensorsAsync()
        {
            await _dbLock.WaitAsync();
            try
            {
                // Trazer para memória primeiro — SQLite não suporta APPLY gerado pelo GroupBy complexo
                var rows = await _db.SensorReadings
                    .Select(r => new { r.SensorId, r.Zone, r.Type, r.Timestamp })
                    .ToListAsync();

                return rows
                    .GroupBy(r => new { r.SensorId, r.Zone })
                    .Select(g => new
                    {
                        sensorId    = g.Key.SensorId,
                        zone        = g.Key.Zone,
                        count       = g.Count(),
                        lastReading = g.Max(r => r.Timestamp),
                        types       = g.Select(r => r.Type).Distinct().ToList()
                    })
                    .OrderBy(s => s.sensorId)
                    .ToList();
            }
            finally { _dbLock.Release(); }
        }

        private async Task<object> GetReadingsAsync(string? sensorId, string? type, int hours)
        {
            await _dbLock.WaitAsync();
            try
            {
                var since = DateTime.UtcNow.AddHours(-hours);
                var q = _db.SensorReadings.Where(r => r.Timestamp >= since);
                if (!string.IsNullOrEmpty(sensorId)) q = q.Where(r => r.SensorId == sensorId);
                if (!string.IsNullOrEmpty(type))     q = q.Where(r => r.Type == type);

                return await q
                    .OrderByDescending(r => r.Timestamp)
                    .Take(200)
                    .Select(r => new
                    {
                        timestamp = r.Timestamp.ToString("o"),
                        sensorId  = r.SensorId,
                        zone      = r.Zone,
                        type      = r.Type,
                        value     = r.Value,
                        unit      = r.Unit,
                        quality   = r.Quality,
                        isOutlier = r.IsOutlier,
                        source    = r.Source
                    })
                    .ToListAsync();
            }
            finally { _dbLock.Release(); }
        }

        private async Task<object> GetStatsAsync()
        {
            await _dbLock.WaitAsync();
            try
            {
                var rows = await _db.SensorReadings
                    .Select(r => new { r.SensorId, r.Type, r.Value, r.IsOutlier, r.Timestamp })
                    .ToListAsync();

                return rows
                    .GroupBy(r => new { r.SensorId, r.Type })
                    .Select(g => new
                    {
                        sensorId = g.Key.SensorId,
                        type     = g.Key.Type,
                        count    = g.Count(),
                        avg      = g.Average(r => r.Value),
                        min      = g.Min(r => r.Value),
                        max      = g.Max(r => r.Value),
                        outliers = g.Count(r => r.IsOutlier),
                        last     = g.Max(r => r.Timestamp)
                    })
                    .OrderBy(g => g.sensorId)
                    .ToList();
            }
            finally { _dbLock.Release(); }
        }

        private async Task<object> GetAnalysesAsync()
        {
            await _dbLock.WaitAsync();
            try
            {
                var items = await _db.AnalysisResults
                    .OrderByDescending(a => a.CreatedAt)
                    .Take(10)
                    .ToListAsync();

                return items.Select(a => new
                {
                    id           = a.Id,
                    analysisType = a.AnalysisType,
                    sensorId     = a.SensorId,
                    dataType     = a.DataType,
                    zone         = a.Zone,
                    createdAt    = a.CreatedAt.ToString("o"),
                    result       = JsonDocument.Parse(a.ResultJson).RootElement
                }).ToList();
            }
            finally { _dbLock.Release(); }
        }

        private async Task<object> TriggerAnalysisAsync(string body)
        {
            try
            {
                using var doc   = JsonDocument.Parse(body);
                string sensorId = doc.RootElement.TryGetProperty("sensorId", out var s) ? s.GetString()! : "*";
                string dataType = doc.RootElement.TryGetProperty("dataType", out var t) ? t.GetString()! : "*";
                int    hours    = doc.RootElement.TryGetProperty("hours", out var hh)   ? hh.GetInt32()  : 24;

                var end   = DateTime.UtcNow;
                var start = end.AddHours(-hours);

                // Calcular stats locais
                await _dbLock.WaitAsync();
                List<double> vals;
                try
                {
                    var q = _db.SensorReadings.Where(r => r.Timestamp >= start && r.Timestamp <= end);
                    if (sensorId != "*") q = q.Where(r => r.SensorId == sensorId);
                    if (dataType != "*") q = q.Where(r => r.Type == dataType);
                    vals = await q.Select(r => r.Value).ToListAsync();
                }
                finally { _dbLock.Release(); }

                if (vals.Count == 0)
                    return new { status = "error", message = "Sem dados no periodo especificado." };

                double avg = vals.Average();
                double mn  = vals.Min();
                double mx  = vals.Max();
                double std = Math.Sqrt(vals.Average(v => Math.Pow(v - avg, 2)));

                // Chamar RPC
                var rpcResp = await _rpc.AnalyzeReadingsAsync(sensorId, dataType, start, end);

                var result = new
                {
                    status   = "ok",
                    sensorId, dataType,
                    period   = new { start = start.ToString("o"), end = end.ToString("o") },
                    local    = new { count = vals.Count, avg, min = mn, max = mx, stdDev = std },
                    rpc      = rpcResp != null ? new { rpcResp.Trend, rpcResp.Status } : null
                };

                // Guardar na BD
                string json = JsonSerializer.Serialize(result);
                await _dbLock.WaitAsync();
                try
                {
                    _db.AnalysisResults.Add(new AnalysisResultEntity
                    {
                        SensorId     = sensorId,
                        DataType     = dataType,
                        AnalysisType = "STATS",
                        ResultJson   = json,
                        StartPeriod  = start,
                        EndPeriod    = end,
                        CreatedAt    = DateTime.UtcNow
                    });
                    await _db.SaveChangesAsync();
                }
                finally { _dbLock.Release(); }

                return result;
            }
            catch (Exception ex)
            {
                return new { status = "error", message = ex.Message };
            }
        }

        private async Task<object> TriggerRiskAsync(string body)
        {
            try
            {
                using var doc = JsonDocument.Parse(body);
                string zone   = doc.RootElement.TryGetProperty("zone", out var z) ? z.GetString()! : "geral";

                // Leituras mais recentes por sensor/tipo
                await _dbLock.WaitAsync();
                List<(string sid, string dtype, double val, string unit)> latest;
                try
                {
                    var q = _db.SensorReadings.AsQueryable();
                    if (zone != "geral") q = q.Where(r => r.Zone == zone);

                    var rawRows = await q
                        .Select(r => new { r.SensorId, r.Type, r.Value, r.Unit, r.Timestamp })
                        .ToListAsync();

                    latest = rawRows
                        .GroupBy(r => new { r.SensorId, r.Type })
                        .Select(g =>
                        {
                            var newest = g.OrderByDescending(r => r.Timestamp).First();
                            return (newest.SensorId, newest.Type, newest.Value, newest.Unit);
                        })
                        .ToList();
                }
                finally { _dbLock.Release(); }

                if (latest.Count == 0)
                    return new { status = "error", message = "Sem dados para calcular risco." };

                var rpcResp = await _rpc.PredictHealthRiskAsync(zone, latest);

                if (rpcResp == null)
                    return new { status = "error", message = "AnalysisService nao disponivel." };

                var result = new
                {
                    status          = "ok",
                    zone,
                    riskLevel       = rpcResp.RiskLevel,
                    riskScore       = rpcResp.RiskScore,
                    summary         = rpcResp.Summary,
                    recommendations = rpcResp.Recommendations.ToList()
                };

                string json = JsonSerializer.Serialize(result);
                await _dbLock.WaitAsync();
                try
                {
                    _db.AnalysisResults.Add(new AnalysisResultEntity
                    {
                        SensorId     = "*",
                        DataType     = "*",
                        AnalysisType = "RISK",
                        ResultJson   = json,
                        StartPeriod  = DateTime.UtcNow.AddHours(-1),
                        EndPeriod    = DateTime.UtcNow,
                        CreatedAt    = DateTime.UtcNow,
                        Zone         = zone
                    });
                    await _db.SaveChangesAsync();
                }
                finally { _dbLock.Release(); }

                return result;
            }
            catch (Exception ex)
            {
                return new { status = "error", message = ex.Message };
            }
        }

        // ── Helpers ───────────────────────────────────────────────────────────

        private async Task ServeJson(HttpListenerResponse resp, object data)
        {
            string json = JsonSerializer.Serialize(data, new JsonSerializerOptions { WriteIndented = false });
            byte[] buf  = Encoding.UTF8.GetBytes(json);
            resp.ContentType     = "application/json; charset=utf-8";
            resp.ContentLength64 = buf.Length;
            await resp.OutputStream.WriteAsync(buf);
        }

        private async Task ServeHtml(HttpListenerResponse resp)
        {
            // Ler o ficheiro HTML em runtime (evita problemas com strings verbatim em C#)
            string htmlPath = Path.Combine(AppContext.BaseDirectory, "Web", "dashboard.html");
            string html = File.Exists(htmlPath)
                ? await File.ReadAllTextAsync(htmlPath)
                : "<html><body><h1>dashboard.html nao encontrado</h1></body></html>";
            byte[] buf = Encoding.UTF8.GetBytes(html);
            resp.ContentType     = "text/html; charset=utf-8";
            resp.ContentLength64 = buf.Length;
            await resp.OutputStream.WriteAsync(buf);
        }

    }
}
