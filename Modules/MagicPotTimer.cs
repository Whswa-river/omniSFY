using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Numerics;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Dalamud.Bindings.ImGui;
using Dalamud.Game.Command;
using Dalamud.Plugin.Services;
using FFXIVClientStructs.FFXIV.Client.System.String;
using FFXIVClientStructs.FFXIV.Client.UI;
using OmniToolbox.Common.Module.Abstractions;
using OmniToolbox.Common.Module.Enums;
using OmniToolbox.Common.Module.Models;
using OmniToolbox.Host;
using OmniToolbox.Lifecycle;
using OmniToolbox.UI;
using OmniToolbox.UI.Controls;
using OmniToolbox.UI.Theme;
using OmenTools.OmenService;

namespace OmniToolbox.TreeHouseOnline;

internal sealed class CrowdsourceInstance
{
    [JsonPropertyName("zoneServerID")]
    public long ZoneServerID { get; set; }

    [JsonPropertyName("lastReceivedAt")]
    public long LastReceivedAt { get; set; }

    [JsonPropertyName("eventLastSeen")]
    public Dictionary<string, EventLastSeen> EventLastSeen { get; set; } = new();
}

internal sealed class EventLastSeen
{
    [JsonPropertyName("lastSpawnedAt")]
    public long LastSpawnedAt { get; set; }
}

internal sealed class RealtimeMessage
{
    [JsonPropertyName("type")]
    public string? Type { get; set; }

    [JsonPropertyName("serverTime")]
    public long? ServerTime { get; set; }

    [JsonPropertyName("instances")]
    public List<CrowdsourceInstance>? Instances { get; set; }

    [JsonPropertyName("instance")]
    public CrowdsourceInstance? Instance { get; set; }

    [JsonPropertyName("zoneServerID")]
    public long? ZoneServerID { get; set; }
}

internal sealed class ReportEvent
{
    [JsonPropertyName("eventType")]
    public string EventType { get; set; } = "FATE";

    [JsonPropertyName("eventID")]
    public int EventID { get; set; }

    [JsonPropertyName("spawnedAt")]
    public long SpawnedAt { get; set; }

    [JsonPropertyName("observedState")]
    public string ObservedState { get; set; } = "Battle";
}

internal sealed class ReportRequest
{
    [JsonPropertyName("schemaVersion")]
    public int SchemaVersion { get; set; } = 2;

    [JsonPropertyName("currentWorldID")]
    public int CurrentWorldID { get; set; }

    [JsonPropertyName("dataCenterID")]
    public int DataCenterID { get; set; }

    [JsonPropertyName("territoryID")]
    public int TerritoryID { get; set; }

    [JsonPropertyName("zoneServerID")]
    public long ZoneServerID { get; set; }

    [JsonPropertyName("observedAt")]
    public long ObservedAt { get; set; }

    [JsonPropertyName("reporterEpochID")]
    public string ReporterEpochID { get; set; } = string.Empty;

    [JsonPropertyName("pluginVersion")]
    public string PluginVersion { get; set; } = "1.0.0";

    [JsonPropertyName("events")]
    public List<ReportEvent> Events { get; set; } = new();
}

internal sealed class ReportResponse
{
    [JsonPropertyName("requestID")]
    public string RequestID { get; set; } = string.Empty;

    [JsonPropertyName("serverTime")]
    public long ServerTime { get; set; }

    [JsonPropertyName("samplingRate")]
    public double SamplingRate { get; set; }

    [JsonPropertyName("activeReporterCount")]
    public int ActiveReporterCount { get; set; }

    [JsonPropertyName("activeInstanceCount")]
    public int ActiveInstanceCount { get; set; }
}

internal sealed class SamplingConfig
{
    [JsonPropertyName("uploadEnabled")]
    public bool UploadEnabled { get; set; }

    [JsonPropertyName("globalSamplingRate")]
    public double GlobalSamplingRate { get; set; }

    [JsonPropertyName("dataCenterSamplingRates")]
    public Dictionary<int, double> DataCenterSamplingRates { get; set; } = new();
}

[Serializable]
public sealed class MagicPotTimerConfig
{
    public int DataCenterId { get; set; } = 101;
    public bool UseAutoDetect { get; set; } = true;
    public long ManualInstanceId { get; set; }
    public bool ShowOverlay { get; set; } = false;
}

internal sealed class MagicPotClient
{
    public const string Host = "ce-crowdsource.atmoomen.top";

    private readonly ConcurrentDictionary<long, CrowdsourceInstance> instances = new();
    private readonly HashSet<string> uploadedEvents = new();
    private long serverTimeOffsetMs;

    public IReadOnlyDictionary<long, CrowdsourceInstance> Instances => instances;
    public long ServerTimeOffsetMs => Interlocked.Read(ref serverTimeOffsetMs);
    public long ServerNowMs => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + ServerTimeOffsetMs;
    public bool IsConnected { get; private set; }

    public async Task RunAsync(int dataCenterId, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await ConnectAndReceiveAsync(dataCenterId, ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
            }

            if (ct.IsCancellationRequested)
            {
                break;
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(3), ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        IsConnected = false;
    }

    private async Task ConnectAndReceiveAsync(int dataCenterId, CancellationToken ct)
    {
        using var socket = new ClientWebSocket();
        socket.Options.KeepAliveInterval = TimeSpan.FromSeconds(30);
        socket.Options.SetRequestHeader("Origin", $"https://{Host}");
        socket.Options.SetRequestHeader("User-Agent", "OmniToolbox.MagicPotTimer/1.0");

        await socket.ConnectAsync(new Uri($"wss://{Host}/v1/realtime/{dataCenterId}"), ct);
        IsConnected = true;

        var buffer = new byte[256 * 1024];
        var builder = new StringBuilder();

        while (socket.State == WebSocketState.Open && !ct.IsCancellationRequested)
        {
            var result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), ct);

            if (result.MessageType == WebSocketMessageType.Close)
            {
                break;
            }

            builder.Append(Encoding.UTF8.GetString(buffer, 0, result.Count));

            if (!result.EndOfMessage)
            {
                continue;
            }

            var text = builder.ToString();
            builder.Clear();
            HandleMessage(text);
        }

        IsConnected = false;
    }

    private void HandleMessage(string text)
    {
        try
        {
            var message = JsonSerializer.Deserialize<RealtimeMessage>(text);
            if (message is null)
            {
                return;
            }

            if (message.ServerTime is { } serverTime)
            {
                var offset = serverTime * 1000 - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                Interlocked.Exchange(ref serverTimeOffsetMs, offset);
            }

            switch (message.Type)
            {
                case "snapshot" when message.Instances is not null:
                    instances.Clear();
                    foreach (var instance in message.Instances)
                    {
                        instances[instance.ZoneServerID] = instance;
                    }
                    break;

                case "instance.updated" when message.Instance is not null:
                    var oldInstance = instances.TryGetValue(message.Instance.ZoneServerID, out var existing) ? existing : null;
                    instances[message.Instance.ZoneServerID] = message.Instance;
                    _ = Task.Run(() => CheckAndReportNewEvents(message.Instance, oldInstance));
                    break;

                case "instance.expired" when message.ZoneServerID is { } expiredId:
                    instances.TryRemove(expiredId, out _);
                    break;
            }
        }
        catch (JsonException)
        {
        }
    }

    private async Task CheckAndReportNewEvents(CrowdsourceInstance newInstance, CrowdsourceInstance? oldInstance)
    {
        try
        {
            var serverNow = ServerNowMs / 1000;
            var newEvents = new List<ReportEvent>();

            foreach (var kv in newInstance.EventLastSeen)
            {
                var key = $"{newInstance.ZoneServerID}:{kv.Key}";
                if (uploadedEvents.Contains(key))
                    continue;

                if (kv.Value.LastSpawnedAt <= 0)
                    continue;

                if (oldInstance?.EventLastSeen.TryGetValue(kv.Key, out var oldSeen) == true
                    && oldSeen.LastSpawnedAt >= kv.Value.LastSpawnedAt)
                    continue;

                var parts = kv.Key.Split(':');
                if (parts.Length != 3)
                    continue;

                if (!int.TryParse(parts[0], out var territoryId))
                    continue;

                var eventType = parts[1];
                if (!int.TryParse(parts[2], out var eventId))
                    continue;

                if (serverNow - kv.Value.LastSpawnedAt > 2100)
                    continue;

                newEvents.Add(new ReportEvent
                {
                    EventType = eventType,
                    EventID = eventId,
                    SpawnedAt = kv.Value.LastSpawnedAt,
                    ObservedState = "Battle",
                });

                uploadedEvents.Add(key);
            }

            if (newEvents.Count > 0)
            {
                var firstKey = newInstance.EventLastSeen.Keys.First();
                var firstParts = firstKey.Split(':');
                if (firstParts.Length == 3 && int.TryParse(firstParts[0], out var territoryId))
                {
                    await ReportEventsAsync(101, territoryId, newInstance.ZoneServerID, newEvents);
                }
            }

            if (uploadedEvents.Count > 10000)
            {
                var toRemove = uploadedEvents.Take(5000).ToList();
                foreach (var item in toRemove)
                    uploadedEvents.Remove(item);
            }
        }
        catch
        {
        }
    }

    private static readonly System.Net.Http.HttpClient httpClient = new();
    private readonly string reporterEpochID = Guid.NewGuid().ToString("N");
    private SamplingConfig? samplingConfig;

    public async Task<SamplingConfig?> GetSamplingConfigAsync(CancellationToken ct = default)
    {
        try
        {
            var url = $"https://{Host}/assets/sampling.json";
            var response = await httpClient.GetAsync(url, ct);
            response.EnsureSuccessStatusCode();
            var json = await response.Content.ReadAsStringAsync(ct);
            samplingConfig = JsonSerializer.Deserialize<SamplingConfig>(json);
            return samplingConfig;
        }
        catch
        {
            return null;
        }
    }

    public async Task<ReportResponse?> ReportAsync(
        int dataCenterID,
        int territoryID,
        long zoneServerID,
        List<ReportEvent> events,
        CancellationToken ct = default)
    {
        try
        {
            if (samplingConfig is null)
                await GetSamplingConfigAsync(ct);

            if (samplingConfig is { UploadEnabled: false })
                return null;

            var request = new ReportRequest
            {
                DataCenterID = dataCenterID,
                TerritoryID = territoryID,
                ZoneServerID = zoneServerID,
                ObservedAt = ServerNowMs / 1000,
                ReporterEpochID = reporterEpochID,
                Events = events,
            };

            var json = JsonSerializer.Serialize(request);
            var content = new System.Net.Http.StringContent(json, Encoding.UTF8, "application/json");
            var response = await httpClient.PostAsync($"https://{Host}/v1/reports", content, ct);
            response.EnsureSuccessStatusCode();
            var responseJson = await response.Content.ReadAsStringAsync(ct);
            return JsonSerializer.Deserialize<ReportResponse>(responseJson);
        }
        catch
        {
            return null;
        }
    }

    public async Task<ReportResponse?> ReportEventsAsync(
        int dataCenterID,
        int territoryID,
        long zoneServerID,
        IEnumerable<ReportEvent> events,
        CancellationToken ct = default)
    {
        var eventList = events.ToList();
        if (eventList.Count == 0)
            return null;

        return await ReportAsync(dataCenterID, territoryID, zoneServerID, eventList, ct);
    }
}

internal sealed class FateEvent
{
    public long TerritoryId { get; set; }
    public string EventType { get; set; } = string.Empty;
    public int EventId { get; set; }
    public string Name { get; set; } = string.Empty;
    public long LastSpawnedAt { get; set; }
    public bool IsNaturalSpawn { get; set; }
    public int CooldownSeconds { get; set; }
    public bool IsNext { get; set; }
}

internal sealed class AreaEventDef
{
    public required int Id { get; init; }
    public required string Name { get; init; }
    public bool IsNaturalSpawn { get; init; }
    public int? CooldownOverride { get; init; }
}

internal sealed class AreaDefinition
{
    public required string Name { get; init; }
    public required long[] TerritoryIds { get; init; }
    public required string EventType { get; init; }
    public required int DefaultCooldownSeconds { get; init; }
    public int ToleranceSeconds { get; init; } = 300;
    public required AreaEventDef[] Events { get; init; }
}

internal sealed class MagicPotEventState
{
    public required int EventId { get; init; }
    public required string Name { get; init; }
    public bool IsNaturalSpawn { get; init; }
    public int CooldownSeconds { get; init; }
    public bool IsNext { get; set; }
    public long LastSpawnedAt { get; set; }
}

internal sealed class AreaPrediction
{
    public required string AreaName { get; init; }
    public required long TerritoryId { get; init; }
    public bool PredictionActive { get; set; }
    public long RefreshAt { get; set; }
    public string? CooldownLabel { get; set; }
    public List<MagicPotEventState> Events { get; } = new();
}

internal static class MagicPotPredictor
{
    private const string EventTypeFATE = "FATE";
    private const string EventTypeCE = "CE";

    public static readonly IReadOnlyDictionary<int, string> FateNames = new Dictionary<int, string>
    {
        // 新月岛 魔法罐
        [1976] = "幸福的魔法罐（上）",
        [1977] = "瑟瑟发抖的魔法罐（下）",
        [2072] = "被欺负的魔法罐（上）",
        [2073] = "被吹飞的魔法罐（下）",

        // 常风之地
        [1332] = "舞动花王——科里多仙人刺",
        [1348] = "章鱼统领——常风领主",
        [1333] = "绝命美声——忒勒斯",
        [1328] = "御驾亲征——常风皇帝",
        [1344] = "行尸走肉——卡利斯托",
        [1347] = "无主傀儡——群偶",
        [1345] = "强风妖精——哲罕南",
        [1334] = "贪食者——阿米特",
        [1335] = "兽脚怪人——盖因",
        [1336] = "腐臭贤者——庞巴德",
        [1339] = "幻魔蝎——塞尔凯特",
        [1346] = "播种者——武断魔花茱莉卡",
        [1343] = "胜利象征——白骑士",
        [1337] = "巨人的复仇——波吕斐摩斯",
        [1342] = "狂怒怪鸟——阔步西牟鸟",
        [1341] = "放火大王——极其危险物质",
        [1331] = "狂乱暗龙——法夫纳",
        [1340] = "异界魔犬——阿玛洛克",
        [1338] = "魔王之后——拉玛什图",
        [1329] = "暴风魔王——帕祖祖",

        // 恒冰之地
        [1367] = "雪上的幸福兔",
        [1368] = "盯上宝石的幸福兔",
        [1351] = "纯白的支配者——雪之女王",
        [1369] = "腐烂的读书家——塔克西姆",
        [1353] = "灰壳的鳞王——灰烬龙",
        [1354] = "地壳变动之谜——异形魔虫",
        [1355] = "融雪的化身——安娜波",
        [1366] = "五行眼的主人——白泽",
        [1357] = "移动的雪洞——雪屋王",
        [1356] = "硬质的病魔——阿萨格",
        [1352] = "家畜的慈母——苏罗毗",
        [1360] = "圆桌的雾王——亚瑟罗王",
        [1358] = "唇亡齿寒",
        [1361] = "野牛的救世主——优雷卡圣牛",
        [1362] = "雷云的魔兽——哈达约什",
        [1359] = "太阳的使者——荷鲁斯",
        [1363] = "暗眼王——总领安哥拉·曼纽",
        [1365] = "模仿犯——复制魔花凯西",
        [1364] = "苍蓝冰刃——娄希",

        // 涌火之地
        [1407] = "瞄准珊瑚的幸福兔",
        [1408] = "困入岩石的幸福兔",
        [1388] = "洁白的惨叫——琉科西亚",
        [1389] = "狰狞的雷兽——佛劳洛斯",
        [1390] = "妖异中的辩论家——诡辩者",
        [1391] = "恐怖的人偶——格拉菲亚卡内",
        [1392] = "图书守护者——阿斯卡拉福斯",
        [1393] = "深渊贵族——巴钦大公爵",
        [1394] = "闪电的指挥者——埃托洛斯",
        [1395] = "灼热的刺剑——来萨特",
        [1396] = "炎热霸主——火巨人",
        [1397] = "落泪的海燕——伊丽丝",
        [1398] = "奇迹的生还者——佣兵雷姆普里克斯",
        [1399] = "雷兽统领——闪电督军",
        [1400] = "樵夫杰科的死亡对决",
        [1401] = "智慧与战斗之母——明眸",
        [1402] = "相反的双子——阴·阳",
        [1403] = "嘲讽的霜狼——斯库尔",
        [1404] = "炎蝶的女王——彭忒西勒亚",

        // 丰水之地
        [1425] = "戏水的幸福兔",
        [1412] = "奇怪的乌贼——卡拉墨鱼",
        [1413] = "暴虐的魔兽——剑齿象",
        [1414] = "落泪的君主——摩洛",
        [1415] = "惊鸿艳影——皮艾萨邪鸟",
        [1416] = "高傲的猎人——霜鬃猎魔",
        [1417] = "浴血的妖妃——达佛涅",
        [1418] = "异界的锻冶王——戈尔德马尔王",
        [1419] = "食妖植物——琉刻",
        [1420] = "业火狮子王——巴龙",
        [1421] = "魔蛇女王——刻托",
        [1423] = "水晶之龙——起源守望者",
        [1424] = "未知的威胁——未确认飞行物体",
        [1422] = "兵武塔调查支援",
    };

    public static readonly IReadOnlyDictionary<int, string> CeNames = new Dictionary<int, string>
    {
        // 新月岛 南征之章
        [33] = "脑髓爱好者——夺心魔",
        [34] = "黑色连队",
        [35] = "愤怒的人造人——新月狂战士",
        [36] = "潜影撕裂者——死亡爪",
        [37] = "挣脱封印的大妖异——回廊恶魔",
        [38] = "拟造使魔——水晶龙",
        [39] = "双极的造物——神秘土偶",
        [40] = "石制骑士团",
        [41] = "传说中的鲨鱼——尼姆瓣齿鲨",
        [42] = "双足狮人——跃立狮",
        [43] = "防卫指令",
        [44] = "厌鸟巨兽——进化加鲁拉",
        [45] = "贩卖诅咒的商贩——金钱龟",
        [46] = "城塞守卫——复原狮像",
        [47] = "昏暗妖魂——鬼火苗",
        [48] = "两歧塔 力之塔",

        // 新月岛 北征之章
        [49] = "四颚斧花——提蔛",
        [50] = "魔女复制体——卡洛菲斯提莉二重身",
        [51] = "纯白守护者——雪石膏之剑",
        [52] = "禁书化形——古术魔典",
        [53] = "暗红尸骸——赤龙",
        [54] = "暴食咒鬼——阿尔戈尔",
        [55] = "残暴的母蜘蛛——新月阿剌克涅",
        [56] = "叛逆使魔——负隅宝石兽",
        [57] = "天道好轮回——魔亡灵法师",
        [58] = "求道的人造人——神木巨人",
        [59] = "诅咒的继承者——惨白魔人",
        [60] = "魔法军团——小小法师",
        [61] = "孤岛的绑架犯——诱拐魔",
        [62] = "苏醒的多头龙——魔许德拉",
        [63] = "拟态使魔——变形法师",
        [64] = "两歧塔 魔之塔",

        // 南方博兹雅战线
        [16] = "帝国湖岸堡攻城战",
        [1] = "腐烂蔬菜——皮里福尔",
        [2] = "战争妖犬——恐惧妖犬",
        [3] = "高火力陆战魔导兵器——守夜",
        [4] = "新型飞行型魔导装甲——加百列",
        [5] = "黑死鸟——阿克巴巴",
        [6] = "怨念死灵——地生人",
        [7] = "红陆行鸟之王——红色彗星",
        [8] = "百兽之王——兽王莱昂",
        [9] = "炎兽训练师——火焰百夫队",
        [10] = "据点防卫魔导兵器——爱国者",
        [11] = "邪眼妖兽——耶鲁",
        [12] = "老练魔法师——铁胆狱火萨托瓦尔",
        [13] = "钢铁魔兽——达因斯莱瓦",
        [14] = "新型铁巨人——魔导劳工X式",
        [15] = "战栗之角——奇尔维尼克",

        // 扎杜诺尔高原
        [32] = "旗舰达尔里阿达号攻略战",
        [17] = "群蛇狂舞——妖战百人队",
        [18] = "试制型飞行型魔导装甲——黑色燃焰",
        [19] = "惨无人道的强化兵——超级调整兵达波格",
        [20] = "复制告密者——第四军团谢米哈扎",
        [21] = "焦土魔蝎——赫德提特",
        [22] = "钢铁人马——魔导骑兵大队",
        [23] = "第四军团军政官——梅内纽斯",
        [24] = "异界魔王——汉比",
        [25] = "邪恶冰狼——恶名苍狼",
        [26] = "复制魔人——第四军团贝利亚斯",
        [27] = "新兵器投入——机甲百人队",
        [28] = "有角凶鸟——阿尔科诺斯特",
        [29] = "复制统治者——第四军团哈修马利姆",
        [30] = "光辉虹蛇——阿依达",
        [31] = "战栗的百兽之王——兽王莱昂",
    };

    private static readonly HashSet<int> NaturalSpawnEventIds =
    [
        // 帝国湖岸堡攻城战
        16,
        // 旗舰达尔里阿达号攻略战
        32,
        // 幸福兔
        1367, 1368, // 恒冰
        1407, 1408, // 涌火
        1425,       // 丰水
    ];

    private static readonly AreaDefinition[] Areas =
    [
        // ===== 新月岛 =====
        new()
        {
            Name = "南征之章", TerritoryIds = [1252], EventType = "FATE",
            DefaultCooldownSeconds = 1800, ToleranceSeconds = 2100,
            Events =
            [
                new() { Id = 1976, Name = "幸福的魔法罐（上）" },
                new() { Id = 1977, Name = "瑟瑟发抖的魔法罐（下）" },
            ],
        },
        new()
        {
            Name = "北征之章", TerritoryIds = [1346], EventType = "FATE",
            DefaultCooldownSeconds = 1800, ToleranceSeconds = 2100,
            Events =
            [
                new() { Id = 2073, Name = "被吹飞的魔法罐（下）" },
                new() { Id = 2072, Name = "被欺负的魔法罐（上）" },
            ],
        },

        // ===== 优雷卡 =====
        new()
        {
            Name = "常风之地", TerritoryIds = [732], EventType = "FATE",
            DefaultCooldownSeconds = 7200, ToleranceSeconds = 7500,
            Events =
            [
                new() { Id = 1332, Name = "舞动花王——科里多仙人刺" },
                new() { Id = 1348, Name = "章鱼统领——常风领主" },
                new() { Id = 1333, Name = "绝命美声——忒勒斯" },
                new() { Id = 1328, Name = "御驾亲征——常风皇帝" },
                new() { Id = 1344, Name = "行尸走肉——卡利斯托" },
                new() { Id = 1347, Name = "无主傀儡——群偶" },
                new() { Id = 1345, Name = "强风妖精——哲罕南" },
                new() { Id = 1334, Name = "贪食者——阿米特" },
                new() { Id = 1335, Name = "兽脚怪人——盖因" },
                new() { Id = 1336, Name = "腐臭贤者——庞巴德" },
                new() { Id = 1339, Name = "幻魔蝎——塞尔凯特" },
                new() { Id = 1346, Name = "播种者——武断魔花茱莉卡" },
                new() { Id = 1343, Name = "胜利象征——白骑士" },
                new() { Id = 1337, Name = "巨人的复仇——波吕斐摩斯" },
                new() { Id = 1342, Name = "狂怒怪鸟——阔步西牟鸟" },
                new() { Id = 1341, Name = "放火大王——极其危险物质" },
                new() { Id = 1331, Name = "狂乱暗龙——法夫纳" },
                new() { Id = 1340, Name = "异界魔犬——阿玛洛克" },
                new() { Id = 1338, Name = "魔王之后——拉玛什图" },
                new() { Id = 1329, Name = "暴风魔王——帕祖祖" },
            ],
        },
        new()
        {
            Name = "恒冰之地", TerritoryIds = [763], EventType = "FATE",
            DefaultCooldownSeconds = 7200, ToleranceSeconds = 7500,
            Events =
            [
                new() { Id = 1367, Name = "雪上的幸福兔", IsNaturalSpawn = true, CooldownOverride = 600 },
                new() { Id = 1368, Name = "盯上宝石的幸福兔", IsNaturalSpawn = true, CooldownOverride = 600 },
                new() { Id = 1351, Name = "纯白的支配者——雪之女王" },
                new() { Id = 1369, Name = "腐烂的读书家——塔克西姆" },
                new() { Id = 1353, Name = "灰壳的鳞王——灰烬龙" },
                new() { Id = 1354, Name = "地壳变动之谜——异形魔虫" },
                new() { Id = 1355, Name = "融雪的化身——安娜波" },
                new() { Id = 1366, Name = "五行眼的主人——白泽" },
                new() { Id = 1357, Name = "移动的雪洞——雪屋王" },
                new() { Id = 1356, Name = "硬质的病魔——阿萨格" },
                new() { Id = 1352, Name = "家畜的慈母——苏罗毗" },
                new() { Id = 1360, Name = "圆桌的雾王——亚瑟罗王" },
                new() { Id = 1358, Name = "唇亡齿寒" },
                new() { Id = 1361, Name = "野牛的救世主——优雷卡圣牛" },
                new() { Id = 1362, Name = "雷云的魔兽——哈达约什" },
                new() { Id = 1359, Name = "太阳的使者——荷鲁斯" },
                new() { Id = 1363, Name = "暗眼王——总领安哥拉·曼纽" },
                new() { Id = 1365, Name = "模仿犯——复制魔花凯西" },
                new() { Id = 1364, Name = "苍蓝冰刃——娄希" },
            ],
        },
        new()
        {
            Name = "涌火之地", TerritoryIds = [795], EventType = "FATE",
            DefaultCooldownSeconds = 7200, ToleranceSeconds = 7500,
            Events =
            [
                new() { Id = 1407, Name = "瞄准珊瑚的幸福兔", IsNaturalSpawn = true, CooldownOverride = 600 },
                new() { Id = 1408, Name = "困入岩石的幸福兔", IsNaturalSpawn = true, CooldownOverride = 600 },
                new() { Id = 1388, Name = "洁白的惨叫——琉科西亚" },
                new() { Id = 1389, Name = "狰狞的雷兽——佛劳洛斯" },
                new() { Id = 1390, Name = "妖异中的辩论家——诡辩者" },
                new() { Id = 1391, Name = "恐怖的人偶——格拉菲亚卡内" },
                new() { Id = 1392, Name = "图书守护者——阿斯卡拉福斯" },
                new() { Id = 1393, Name = "深渊贵族——巴钦大公爵" },
                new() { Id = 1394, Name = "闪电的指挥者——埃托洛斯" },
                new() { Id = 1395, Name = "灼热的刺剑——来萨特" },
                new() { Id = 1396, Name = "炎热霸主——火巨人" },
                new() { Id = 1397, Name = "落泪的海燕——伊丽丝" },
                new() { Id = 1398, Name = "奇迹的生还者——佣兵雷姆普里克斯" },
                new() { Id = 1399, Name = "雷兽统领——闪电督军" },
                new() { Id = 1400, Name = "樵夫杰科的死亡对决" },
                new() { Id = 1401, Name = "智慧与战斗之母——明眸" },
                new() { Id = 1402, Name = "相反的双子——阴·阳" },
                new() { Id = 1403, Name = "嘲讽的霜狼——斯库尔" },
                new() { Id = 1404, Name = "炎蝶的女王——彭忒西勒亚" },
            ],
        },
        new()
        {
            Name = "丰水之地", TerritoryIds = [827], EventType = "FATE",
            DefaultCooldownSeconds = 7200, ToleranceSeconds = 7500,
            Events =
            [
                new() { Id = 1425, Name = "戏水的幸福兔", IsNaturalSpawn = true, CooldownOverride = 600 },
                new() { Id = 1412, Name = "奇怪的乌贼——卡拉墨鱼" },
                new() { Id = 1413, Name = "暴虐的魔兽——剑齿象" },
                new() { Id = 1414, Name = "落泪的君主——摩洛" },
                new() { Id = 1415, Name = "惊鸿艳影——皮艾萨邪鸟" },
                new() { Id = 1416, Name = "高傲的猎人——霜鬃猎魔" },
                new() { Id = 1417, Name = "浴血的妖妃——达佛涅" },
                new() { Id = 1418, Name = "异界的锻冶王——戈尔德马尔王" },
                new() { Id = 1419, Name = "食妖植物——琉刻" },
                new() { Id = 1420, Name = "业火狮子王——巴龙" },
                new() { Id = 1421, Name = "魔蛇女王——刻托" },
                new() { Id = 1423, Name = "水晶之龙——起源守望者" },
                new() { Id = 1424, Name = "未知的威胁——未确认飞行物体" },
                new() { Id = 1422, Name = "兵武塔调查支援" },
            ],
        },

        // ===== 天佑女王 =====
        new()
        {
            Name = "南方博兹雅战线", TerritoryIds = [920], EventType = "CE",
            DefaultCooldownSeconds = 3600, ToleranceSeconds = 3900,
            Events =
            [
                new() { Id = 16, Name = "帝国湖岸堡攻城战", IsNaturalSpawn = true },
                new() { Id = 1, Name = "腐烂蔬菜——皮里福尔" },
                new() { Id = 2, Name = "战争妖犬——恐惧妖犬" },
                new() { Id = 3, Name = "高火力陆战魔导兵器——守夜" },
                new() { Id = 4, Name = "新型飞行型魔导装甲——加百列" },
                new() { Id = 5, Name = "黑死鸟——阿克巴巴" },
                new() { Id = 6, Name = "怨念死灵——地生人" },
                new() { Id = 7, Name = "红陆行鸟之王——红色彗星" },
                new() { Id = 8, Name = "百兽之王——兽王莱昂" },
                new() { Id = 9, Name = "炎兽训练师——火焰百夫队" },
                new() { Id = 10, Name = "据点防卫魔导兵器——爱国者" },
                new() { Id = 11, Name = "邪眼妖兽——耶鲁" },
                new() { Id = 12, Name = "老练魔法师——铁胆狱火萨托瓦尔" },
                new() { Id = 13, Name = "钢铁魔兽——达因斯莱瓦" },
                new() { Id = 14, Name = "新型铁巨人——魔导劳工X式" },
                new() { Id = 15, Name = "战栗之角——奇尔维尼克" },
            ],
        },
        new()
        {
            Name = "扎杜诺尔高原", TerritoryIds = [975], EventType = "CE",
            DefaultCooldownSeconds = 3600, ToleranceSeconds = 3900,
            Events =
            [
                new() { Id = 32, Name = "旗舰达尔里阿达号攻略战", IsNaturalSpawn = true },
                new() { Id = 17, Name = "群蛇狂舞——妖战百人队" },
                new() { Id = 18, Name = "试制型飞行型魔导装甲——黑色燃焰" },
                new() { Id = 19, Name = "惨无人道的强化兵——超级调整兵达波格" },
                new() { Id = 20, Name = "复制告密者——第四军团谢米哈扎" },
                new() { Id = 21, Name = "焦土魔蝎——赫德提特" },
                new() { Id = 22, Name = "钢铁人马——魔导骑兵大队" },
                new() { Id = 23, Name = "第四军团军政官——梅内纽斯" },
                new() { Id = 24, Name = "异界魔王——汉比" },
                new() { Id = 25, Name = "邪恶冰狼——恶名苍狼" },
                new() { Id = 26, Name = "复制魔人——第四军团贝利亚斯" },
                new() { Id = 27, Name = "新兵器投入——机甲百人队" },
                new() { Id = 28, Name = "有角凶鸟——阿尔科诺斯特" },
                new() { Id = 29, Name = "复制统治者——第四军团哈修马利姆" },
                new() { Id = 30, Name = "光辉虹蛇——阿依达" },
                new() { Id = 31, Name = "战栗的百兽之王——兽王莱昂" },
            ],
        },
    ];

    private static readonly Dictionary<long, AreaDefinition> TerritoryToArea = new();
    private static readonly Dictionary<long, List<(string EventType, int EventId)>> EventCatalogDict = new();

    static MagicPotPredictor()
    {
        foreach (var area in Areas)
        {
            foreach (var tid in area.TerritoryIds)
            {
                TerritoryToArea[tid] = area;

                if (!EventCatalogDict.TryGetValue(tid, out var list))
                {
                    list = new List<(string, int)>();
                    EventCatalogDict[tid] = list;
                }

                foreach (var evt in area.Events)
                {
                    list.Add((area.EventType, evt.Id));
                }
            }
        }
    }

    public static IReadOnlyDictionary<long, List<(string EventType, int EventId)>> EventCatalog => EventCatalogDict;

    public static string GetEventName(string eventType, int eventId)
    {
        if (eventType == "FATE" && FateNames.TryGetValue(eventId, out var fateName))
        {
            return fateName;
        }

        if (eventType == "CE" && CeNames.TryGetValue(eventId, out var ceName))
        {
            return ceName;
        }

        return $"{eventType} {eventId}";
    }

    public static bool TryGetArea(long territoryId, out AreaDefinition area)
        => TerritoryToArea.TryGetValue(territoryId, out area!);

    private static string EventKey(string eventType, long territoryId, int eventId)
        => $"{territoryId}:{eventType}:{eventId}";

    public static List<AreaPrediction> Predict(CrowdsourceInstance instance, long serverNowSeconds)
    {
        var result = new List<AreaPrediction>();

        foreach (var area in Areas)
        {
            foreach (var territoryId in area.TerritoryIds)
            {
                var prediction = new AreaPrediction
                {
                    AreaName = area.Name,
                    TerritoryId = territoryId,
                };

                var records = new List<MagicPotEventState>();

                foreach (var evt in area.Events)
                {
                    var state = new MagicPotEventState
                    {
                        EventId = evt.Id,
                        Name = evt.Name,
                        IsNaturalSpawn = evt.IsNaturalSpawn || NaturalSpawnEventIds.Contains(evt.Id),
                        CooldownSeconds = evt.CooldownOverride ?? area.DefaultCooldownSeconds,
                    };

                    var key = EventKey(area.EventType, territoryId, evt.Id);
                    if (instance.EventLastSeen.TryGetValue(key, out var seen))
                    {
                        state.LastSpawnedAt = seen.LastSpawnedAt;
                    }

                    records.Add(state);
                }

                // 找最近出现的触发类事件
                MagicPotEventState? latest = null;
                foreach (var r in records)
                {
                    if (r.IsNaturalSpawn || r.LastSpawnedAt == 0)
                    {
                        continue;
                    }

                    if (latest is null || r.LastSpawnedAt > latest.LastSpawnedAt)
                    {
                        latest = r;
                    }
                }

                if (latest is not null)
                {
                    var cooldown = latest.CooldownSeconds;
                    var tolerance = area.ToleranceSeconds;
                    var predictionExpiresAt = latest.LastSpawnedAt + tolerance;

                    if (serverNowSeconds <= predictionExpiresAt)
                    {
                        prediction.PredictionActive = true;
                        prediction.RefreshAt = latest.LastSpawnedAt + cooldown;

                        var remain = prediction.RefreshAt - serverNowSeconds;
                        prediction.CooldownLabel = remain > 0
                            ? $"剩余 {FormatCountdown(remain)}"
                            : "可触发";

                        // 标记下一个触发类事件
                        var latestIndex = records.IndexOf(latest);
                        var triggeredRecords = records.Where(r => !r.IsNaturalSpawn).ToList();
                        if (triggeredRecords.Count > 1)
                        {
                            var latestTriggerIndex = triggeredRecords.IndexOf(latest);
                            var nextTriggerIndex = (latestTriggerIndex + 1) % triggeredRecords.Count;
                            triggeredRecords[nextTriggerIndex].IsNext = true;
                        }
                    }
                }

                // 幸福兔交替逻辑：恒冰/涌火各有2只，消失后10min另一只出现
                var bunnyEvents = records.Where(r => r.IsNaturalSpawn && r.Name.Contains("幸福兔")).ToList();
                if (bunnyEvents.Count == 2)
                {
                    var a = bunnyEvents[0];
                    var b = bunnyEvents[1];
                    var latestBunny = a.LastSpawnedAt > b.LastSpawnedAt ? a : b;
                    var otherBunny = latestBunny == a ? b : a;

                    if (latestBunny.LastSpawnedAt > 0 && otherBunny.LastSpawnedAt < latestBunny.LastSpawnedAt)
                    {
                        var bunnyRefreshAt = latestBunny.LastSpawnedAt + 600;
                        if (serverNowSeconds <= bunnyRefreshAt + 300)
                        {
                            otherBunny.IsNext = true;
                            if (!prediction.PredictionActive)
                            {
                                prediction.PredictionActive = true;
                                prediction.RefreshAt = bunnyRefreshAt;
                                var bunnyRemain = bunnyRefreshAt - serverNowSeconds;
                                prediction.CooldownLabel = bunnyRemain > 0
                                    ? $"幸福兔剩余 {FormatCountdown(bunnyRemain)}"
                                    : "幸福兔可触发";
                            }
                        }
                    }
                }
                else if (bunnyEvents.Count == 1)
                {
                    var bunny = bunnyEvents[0];
                    if (bunny.LastSpawnedAt > 0)
                    {
                        var bunnyRefreshAt = bunny.LastSpawnedAt + 600;
                        if (serverNowSeconds <= bunnyRefreshAt + 300 && !prediction.PredictionActive)
                        {
                            prediction.PredictionActive = true;
                            prediction.RefreshAt = bunnyRefreshAt;
                            var bunnyRemain = bunnyRefreshAt - serverNowSeconds;
                            prediction.CooldownLabel = bunnyRemain > 0
                                ? $"幸福兔剩余 {FormatCountdown(bunnyRemain)}"
                                : "幸福兔可触发";
                        }
                    }
                }

                prediction.Events.AddRange(records);
                result.Add(prediction);
            }
        }

        return result;
    }

    public static Dictionary<long, List<FateEvent>> GetAllFateEvents(CrowdsourceInstance instance)
    {
        var result = new Dictionary<long, List<FateEvent>>();

        foreach (var kv in instance.EventLastSeen)
        {
            var parts = kv.Key.Split(':');
            if (parts.Length != 3)
            {
                continue;
            }

            var eventType = parts[1];
            if (eventType != EventTypeFATE && eventType != EventTypeCE)
            {
                continue;
            }

            if (!long.TryParse(parts[0], out var territoryId))
            {
                continue;
            }

            if (!int.TryParse(parts[2], out var eventId))
            {
                continue;
            }

            if (!result.TryGetValue(territoryId, out var list))
            {
                list = new List<FateEvent>();
                result[territoryId] = list;
            }

            var isNatural = NaturalSpawnEventIds.Contains(eventId);
            var cooldown = 7200;
            if (TerritoryToArea.TryGetValue(territoryId, out var area))
            {
                var areaEvt = area.Events.FirstOrDefault(e => e.Id == eventId);
                if (areaEvt is not null)
                {
                    isNatural = areaEvt.IsNaturalSpawn || isNatural;
                    cooldown = areaEvt.CooldownOverride ?? area.DefaultCooldownSeconds;
                }
            }

            list.Add(new FateEvent
            {
                TerritoryId = territoryId,
                EventType = eventType,
                EventId = eventId,
                Name = GetEventName(eventType, eventId),
                LastSpawnedAt = kv.Value.LastSpawnedAt,
                IsNaturalSpawn = isNatural,
                CooldownSeconds = cooldown,
            });
        }

        foreach (var kv in EventCatalogDict)
        {
            var territoryId = kv.Key;
            if (!result.TryGetValue(territoryId, out var list))
            {
                list = new List<FateEvent>();
                result[territoryId] = list;
            }

            foreach (var (eventType, eventId) in kv.Value)
            {
                if (!list.Any(e => e.EventType == eventType && e.EventId == eventId))
                {
                    var isNatural = NaturalSpawnEventIds.Contains(eventId);
                    var cooldown = 7200;
                    if (TerritoryToArea.TryGetValue(territoryId, out var area))
                    {
                        var areaEvt = area.Events.FirstOrDefault(e => e.Id == eventId);
                        if (areaEvt is not null)
                        {
                            isNatural = areaEvt.IsNaturalSpawn || isNatural;
                            cooldown = areaEvt.CooldownOverride ?? area.DefaultCooldownSeconds;
                        }
                    }

                    list.Add(new FateEvent
                    {
                        TerritoryId = territoryId,
                        EventType = eventType,
                        EventId = eventId,
                        Name = GetEventName(eventType, eventId),
                        LastSpawnedAt = 0,
                        IsNaturalSpawn = isNatural,
                        CooldownSeconds = cooldown,
                    });
                }
            }
        }

        foreach (var list in result.Values)
        {
            list.Sort((a, b) => b.LastSpawnedAt.CompareTo(a.LastSpawnedAt));
        }

        return result;
    }

    private static string FormatCountdown(long seconds)
    {
        if (seconds < 0)
        {
            return "--:--";
        }

        var span = TimeSpan.FromSeconds(seconds);
        return $"{(int)span.TotalMinutes:D2}:{span.Seconds:D2}";
    }
}

internal static class ChatHelper
{
    public static void SendShoutMessage(string message)
    {
        try
        {
            DalamudServices.Framework.RunOnFrameworkThread(() =>
            {
                unsafe
                {
                    var uiModule = UIModule.Instance();
                    if (uiModule == null)
                    {
                        return;
                    }

                    var shellModule = uiModule->GetRaptureShellModule();
                    if (shellModule == null)
                    {
                        return;
                    }

                    var utf8Command = Utf8String.FromString($"/sh {message}");
                    shellModule->ExecuteCommandInner(utf8Command, uiModule);
                    utf8Command->Dtor();
                }
            });
        }
        catch
        {
        }
    }
}

internal sealed class MagicPotTimerPanel
{
    private readonly MagicPotTimerConfig Config;

    public MagicPotTimerPanel(MagicPotTimerConfig config)
    {
        Config = config;
    }

    public bool Draw()
    {
        var changed = false;

        var show = Config.ShowOverlay;
        if (OmniControls.Checkbox("显示悬浮窗", ref show))
        {
            Config.ShowOverlay = show;
            changed = true;
        }

        ImGui.Spacing();
        ImGui.Separator();
        ImGui.Spacing();
        ImGui.TextWrapped("数据来自紧急遭遇战众包网（ce-crowdsource.atmoomen.top），依赖同实例玩家上报。");

        return changed;
    }
}

public sealed class MagicPotTimer : ModuleBase
{
    public override ModuleInfo Info { get; } = new()
    {
        Title = "众包史官",
        Description = "依赖众包网及本地数据进行CD记录及播报，支持一键喊话报时。覆盖新月岛、优雷卡、天佑女王。",
        Category = ModuleCategory.Daily,
        Author = "斯菲因"
    };

    public override bool HasSettings => true;

    private MagicPotTimerConfig Config = new();
    private readonly MagicPotClient Client = new();
    private MagicPotTimerPanel? Panel;
    private FeatureLifetime? RuntimeLifetime;
    private CancellationTokenSource? Cts;
    private Task? NetworkTask;
    private int ConnectedDataCenter;
    private uint LastTerritoryId;

    public override bool DrawSettings()
    {
        Panel ??= new MagicPotTimerPanel(Config);
        return Panel.Draw();
    }

    protected override void OnEnable()
    {
        var lifetime = new FeatureLifetime();

        try
        {
            Panel ??= new MagicPotTimerPanel(Config);

            if (!FrameworkManager.Instance().Reg(OnUpdate))
            {
                throw new InvalidOperationException("MagicPotTimer framework registration failed.");
            }
            lifetime.Add(() => FrameworkManager.Instance().Unreg(OnUpdate));

            DalamudServices.PluginInterface.UiBuilder.Draw += DrawOverlay;
            lifetime.Add(() => DalamudServices.PluginInterface.UiBuilder.Draw -= DrawOverlay);

            CommandManager.Instance().AddSubCommand("sg", new CommandInfo(OnToggleOverlay));
            lifetime.Add(() => CommandManager.Instance().RemoveSubCommand("sg"));

            CommandManager.Instance().AddSubCommand("sgce", new CommandInfo(OnReportCE));
            lifetime.Add(() => CommandManager.Instance().RemoveSubCommand("sgce"));

            CommandManager.Instance().AddSubCommand("sggz", new CommandInfo(OnReportPot));
            lifetime.Add(() => CommandManager.Instance().RemoveSubCommand("sggz"));

            StartClient();

            RuntimeLifetime = lifetime;
        }
        catch
        {
            RuntimeLifetime = null;
            lifetime.Dispose();
            throw;
        }
    }

    protected override void OnDisable()
    {
        StopClient();

        var lifetime = RuntimeLifetime;
        RuntimeLifetime = null;
        lifetime?.Dispose();
    }

    private void OnToggleOverlay(string command, string arguments)
    {
        Config.ShowOverlay = !Config.ShowOverlay;
    }

    private void OnReportCE(string command, string arguments)
    {
        var targetId = GameState.ZoneServerID;
        if (targetId == 0) return;

        if (!Client.Instances.TryGetValue(targetId, out var instance)) return;

        var serverNow = Client.ServerNowMs / 1000;
        var currentTerritoryId = GameState.TerritoryType;
        var allFateEvents = MagicPotPredictor.GetAllFateEvents(instance);

        if (currentTerritoryId is 1252 or 1346)
        {
            foreach (var kv in allFateEvents)
            {
                var territoryId = kv.Key;
                var events = kv.Value;
                if (currentTerritoryId == 1252 && territoryId != 1252) continue;
                if (currentTerritoryId == 1346 && territoryId != 1346) continue;

                var ceEvents = events.Where(e => e.EventType == "CE").ToList();
                var knownEvents = ceEvents.Where(e => e.LastSpawnedAt > 0).ToList();
                var parts = knownEvents.Select(evt =>
                {
                    var elapsed = serverNow - evt.LastSpawnedAt;
                    if (elapsed >= 3600) return $"{evt.Name} 可触发";
                    return $"{evt.Name} {FormatTime(evt.LastSpawnedAt)}";
                }).ToList();

                if (parts.Count > 0)
                {
                    var msg = $"以下为各CE的出现时间（CD为1小时）{string.Join(" || ", parts)}";
                    ChatHelper.SendShoutMessage(msg);
                }
            }
        }
        else
        {
            foreach (var kv in allFateEvents)
            {
                var territoryId = kv.Key;
                var events = kv.Value;
                var isEureka = territoryId is 732 or 763 or 795 or 827;
                var cdLabel = territoryId switch
                {
                    920 or 975 => "CD为1小时",
                    _ => "CD为2小时",
                };

                var nmEvents = isEureka
                    ? events.Where(e => !e.Name.Contains("幸福兔")).ToList()
                    : events;

                var knownEvents = nmEvents.Where(e => e.LastSpawnedAt > 0).ToList();
                var parts = knownEvents.Select(evt =>
                {
                    var elapsed = serverNow - evt.LastSpawnedAt;
                    if (elapsed >= evt.CooldownSeconds) return $"{evt.Name} 可触发";
                    return $"{evt.Name} {FormatTime(evt.LastSpawnedAt)}";
                }).ToList();

                if (parts.Count > 0)
                {
                    var msg = $"以下为各事件的出现时间（{cdLabel}）{string.Join(" || ", parts)}";
                    ChatHelper.SendShoutMessage(msg);
                }
            }
        }
    }

    private void OnReportPot(string command, string arguments)
    {
        var targetId = GameState.ZoneServerID;
        if (targetId == 0) return;

        if (!Client.Instances.TryGetValue(targetId, out var instance)) return;

        var serverNow = Client.ServerNowMs / 1000;
        var currentTerritoryId = GameState.TerritoryType;

        if (currentTerritoryId is not (1252 or 1346)) return;

        var predictions = MagicPotPredictor.Predict(instance, serverNow);
        var filteredPredictions = predictions.Where(p =>
        {
            if (currentTerritoryId == 1252) return p.AreaName == "南征之章";
            if (currentTerritoryId == 1346) return p.AreaName == "北征之章";
            return true;
        }).ToList();

        foreach (var p in filteredPredictions)
        {
            if (!p.PredictionActive) continue;

            var nextPot = p.Events.FirstOrDefault(e => e.IsNext);
            var potLabel = nextPot?.Name.Contains("上") == true
                ? "上罐"
                : nextPot?.Name.Contains("下") == true ? "下罐" : "";

            var timeStr = FormatTime(p.RefreshAt);
            ChatHelper.SendShoutMessage($"{potLabel} {timeStr}");
        }
    }

    private void DrawOverlay()
    {
        if (!Config.ShowOverlay) return;

        ImGui.SetNextWindowSize(new Vector2(OmniTheme.Scale(380f), OmniTheme.Scale(300f)), ImGuiCond.FirstUseEver);
        var open = Config.ShowOverlay;
        if (!ImGui.Begin("众包史官", ref open, ImGuiWindowFlags.NoScrollbar))
        {
            ImGui.End();
            return;
        }

        DrawContent();
        ImGui.End();

        if (!open)
        {
            Config.ShowOverlay = false;
        }
    }

    private void DrawContent()
    {
        var targetId = GameState.ZoneServerID;

        var dcName = GetDataCenterName(Config.DataCenterId);

        ImGui.Text("实例 ID:");
        ImGui.SameLine();
        ImGui.TextColored(new Vector4(0.9f, 0.75f, 0.3f, 1f), targetId > 0 ? targetId.ToString() : "未检测到");
        if (!string.IsNullOrEmpty(dcName))
        {
            ImGui.SameLine();
            ImGui.TextDisabled($"({dcName})");
        }

        ImGui.Text("众包网:");
        ImGui.SameLine();
        ImGui.TextColored(
            Client.IsConnected ? new Vector4(0.3f, 0.9f, 0.4f, 1f) : new Vector4(0.9f, 0.3f, 0.3f, 1f),
            Client.IsConnected ? "已连接" : "连接中...");

        ImGui.Separator();

        if (targetId == 0)
        {
            ImGui.TextWrapped("未检测到副本实例 ID。请进入特殊场景探索区域，或在设置中关闭自动检测并手动填写实例 ID。");
            return;
        }

        if (!Client.Instances.TryGetValue(targetId, out var instance))
        {
            ImGui.TextWrapped($"实例 {targetId} 暂无众包数据。\n（需要同实例内有其他玩家上报）");
            return;
        }

        var serverNow = Client.ServerNowMs / 1000;
        var currentTerritoryId = GameState.TerritoryType;
        var allFateEvents = MagicPotPredictor.GetAllFateEvents(instance);

        if (currentTerritoryId is 1252 or 1346)
        {
            DrawOccultCrescent(allFateEvents, instance, serverNow, currentTerritoryId);
            return;
        }

        var relevantTerritories = new List<long>();
        if (MagicPotPredictor.TryGetArea(currentTerritoryId, out _))
        {
            relevantTerritories.Add(currentTerritoryId);
        }
        else
        {
            relevantTerritories.AddRange(allFateEvents.Keys.OrderBy(x => x));
        }

        foreach (var territoryId in relevantTerritories)
        {
            if (!allFateEvents.TryGetValue(territoryId, out var events))
                continue;

            var areaName = territoryId switch
            {
                732 => "常风之地",
                763 => "恒冰之地",
                795 => "涌火之地",
                827 => "丰水之地",
                920 => "南方博兹雅战线",
                975 => "扎杜诺尔高原",
                _ => $"区域 {territoryId}",
            };

            var isEureka = territoryId is 732 or 763 or 795 or 827;
            var cdLabel = areaName switch
            {
                "南方博兹雅战线" or "扎杜诺尔高原" => "CD为1小时",
                _ => "CD为2小时",
            };

            var nmEvents = isEureka
                ? events.Where(e => !e.Name.Contains("幸福兔")).ToList()
                : events;

            var bunnyEvents = isEureka
                ? events.Where(e => e.Name.Contains("幸福兔")).ToList()
                : new List<FateEvent>();

            ImGui.TextColored(new Vector4(0.55f, 0.85f, 1f, 1f), $"■ {areaName}");
            ImGui.SameLine();

            if (OmniControls.SmallButton($"报时##{territoryId}", false))
            {
                var knownEvents = nmEvents.Where(e => e.LastSpawnedAt > 0).ToList();
                var parts = knownEvents.Select(evt =>
                {
                    var elapsed = serverNow - evt.LastSpawnedAt;
                    if (elapsed >= evt.CooldownSeconds)
                        return $"{evt.Name} 可触发";
                    return $"{evt.Name} {FormatTime(evt.LastSpawnedAt)}";
                }).ToList();

                if (parts.Count > 0)
                {
                    var msg = $"以下为各事件的出现时间（{cdLabel}）{string.Join(" || ", parts)}";
                    ChatHelper.SendShoutMessage(msg);
                }
            }

            var areaCooldown = areaName switch
            {
                "南方博兹雅战线" or "扎杜诺尔高原" => 3600,
                _ => 7200,
            };

            DrawEventTableHeader();
            DrawEventTableRows(nmEvents, serverNow, areaCooldown);
            DrawEventTableEnd();

            ImGui.Spacing();

            if (bunnyEvents.Count > 0)
            {
                ImGui.TextColored(new Vector4(1f, 0.85f, 0.3f, 1f), $"■ 幸福兔");
                DrawEventTableHeader();
                DrawEventTableRows(bunnyEvents, serverNow, 600);
                DrawEventTableEnd();
                ImGui.Spacing();
            }
        }
    }

    private void DrawOccultCrescent(
        Dictionary<long, List<FateEvent>> allFateEvents,
        CrowdsourceInstance instance,
        long serverNow,
        uint currentTerritoryId)
    {
        foreach (var kv in allFateEvents)
        {
            var territoryId = kv.Key;
            var events = kv.Value;

            if (currentTerritoryId == 1252 && territoryId != 1252) continue;
            if (currentTerritoryId == 1346 && territoryId != 1346) continue;

            var chapterName = territoryId switch
            {
                1252 => "南征之章",
                1346 => "北征之章",
                _ => $"区域 {territoryId}",
            };

            var ceEvents = events.Where(e => e.EventType == "CE").ToList();

            ImGui.TextColored(new Vector4(0.55f, 0.85f, 1f, 1f), $"■ {chapterName}");
            ImGui.SameLine();

            if (OmniControls.SmallButton($"报时##{territoryId}", false))
            {
                var knownEvents = ceEvents.Where(e => e.LastSpawnedAt > 0).ToList();
                var parts = knownEvents.Select(evt =>
                {
                    var elapsed = serverNow - evt.LastSpawnedAt;
                    if (elapsed >= 3600)
                        return $"{evt.Name} 可触发";
                    return $"{evt.Name} {FormatTime(evt.LastSpawnedAt)}";
                }).ToList();

                if (parts.Count > 0)
                {
                    var msg = $"以下为各CE的出现时间（CD为1小时）{string.Join(" || ", parts)}";
                    ChatHelper.SendShoutMessage(msg);
                }
            }

            DrawEventTableHeader();
            DrawEventTableRows(ceEvents, serverNow, 3600);
            DrawEventTableEnd();
            ImGui.Spacing();
        }

        var predictions = MagicPotPredictor.Predict(instance, serverNow);
        var filteredPredictions = predictions.Where(p =>
        {
            if (currentTerritoryId == 1252) return p.AreaName == "南征之章";
            if (currentTerritoryId == 1346) return p.AreaName == "北征之章";
            return true;
        }).ToList();

        if (filteredPredictions.Count > 0)
        {
            ImGui.Separator();
            ImGui.TextColored(new Vector4(1f, 0.85f, 0.3f, 1f), "■ 魔法罐预测");

            foreach (var p in filteredPredictions)
            {
                if (p.PredictionActive)
                {
                    var remain = p.RefreshAt - serverNow;
                    var nextPot = p.Events.FirstOrDefault(e => e.IsNext);
                    var potLabel = nextPot?.Name.Contains("上") == true
                        ? "上罐"
                        : nextPot?.Name.Contains("下") == true ? "下罐" : "";

                    ImGui.TextColored(
                        new Vector4(0.3f, 1f, 0.5f, 1f),
                        $"下次刷新({potLabel}): {FormatCountdown(remain)}  ({FormatTime(p.RefreshAt)})");
                    ImGui.SameLine();

                    if (OmniControls.SmallButton("报时##pot", false))
                    {
                        var timeStr = FormatTime(p.RefreshAt);
                        ChatHelper.SendShoutMessage($"{potLabel} {timeStr}");
                    }
                }
                else
                {
                    ImGui.TextDisabled("预测未激活（数据过旧）");
                }

                var potEvents = p.Events.Select(e => new FateEvent
                {
                    EventId = e.EventId,
                    Name = e.Name,
                    LastSpawnedAt = e.LastSpawnedAt,
                    IsNaturalSpawn = e.IsNaturalSpawn,
                    CooldownSeconds = e.CooldownSeconds,
                    IsNext = e.IsNext,
                }).ToList();

                DrawEventTableHeader("预测出现时间");
                DrawEventTableRows(potEvents, serverNow, 1800, showPredictTime: true);
                DrawEventTableEnd();
            }
        }
    }

    private static string FormatCountdown(long seconds)
    {
        if (seconds < 0) return "--:--";
        var span = TimeSpan.FromSeconds(seconds);
        return $"{(int)span.TotalMinutes:D2}:{span.Seconds:D2}";
    }

    private static string FormatTime(long unixSeconds)
    {
        if (unixSeconds <= 0) return "--:--";
        return DateTimeOffset.FromUnixTimeSeconds(unixSeconds).ToLocalTime().ToString("HH:mm");
    }

    private static string FormatAgo(long seconds)
    {
        if (seconds < 60) return $"{seconds}秒";
        if (seconds < 3600) return $"{seconds / 60}分";
        return $"{seconds / 3600}时";
    }

    private static void DrawEventTableHeader(string thirdColumn = "可触发时间")
    {
        ImGui.Columns(3, "eventTable", true);
        ImGui.SetColumnWidth(0, OmniTheme.Scale(200f));
        ImGui.SetColumnWidth(1, OmniTheme.Scale(90f));
        ImGui.SetColumnWidth(2, OmniTheme.Scale(90f));
        ImGui.TextColored(new Vector4(0.6f, 0.6f, 0.6f, 1f), "名称");
        ImGui.NextColumn();
        ImGui.TextColored(new Vector4(0.6f, 0.6f, 0.6f, 1f), "上次出现");
        ImGui.NextColumn();
        ImGui.TextColored(new Vector4(0.6f, 0.6f, 0.6f, 1f), thirdColumn);
        ImGui.NextColumn();
        ImGui.Separator();
    }

    private static void DrawEventTableEnd() => ImGui.Columns(1);

    private static void DrawEventTableRows(
        List<FateEvent> events,
        long serverNow,
        int cooldownSeconds,
        bool showPredictTime = false)
    {
        foreach (var evt in events)
        {
            if (evt.IsNext)
                ImGui.TextColored(new Vector4(1f, 0.85f, 0.3f, 1f), evt.Name);
            else
                ImGui.Text(evt.Name);

            ImGui.NextColumn();

            if (evt.LastSpawnedAt == 0)
            {
                ImGui.TextDisabled("未知");
                ImGui.NextColumn();
                ImGui.TextDisabled("未知");
            }
            else
            {
                var elapsed = serverNow - evt.LastSpawnedAt;
                ImGui.Text(FormatTime(evt.LastSpawnedAt));
                ImGui.NextColumn();

                if (showPredictTime)
                {
                    ImGui.Text(FormatTime(evt.LastSpawnedAt + cooldownSeconds));
                }
                else
                {
                    var canTrigger = elapsed >= cooldownSeconds;
                    if (canTrigger)
                        ImGui.TextColored(new Vector4(0.3f, 1f, 0.5f, 1f), "可触发");
                    else
                        ImGui.Text(FormatCountdown(cooldownSeconds - elapsed) + "后");
                }
            }

            ImGui.NextColumn();
        }
    }

    private void OnUpdate(IFramework _)
    {
        var currentTerritory = GameState.TerritoryType;
        if (currentTerritory != LastTerritoryId)
        {
            LastTerritoryId = currentTerritory;

            var detected = DetectDataCenter();
            if (detected != Config.DataCenterId)
            {
                Config.DataCenterId = detected;
                StopClient();
            }
        }

        if (ConnectedDataCenter == Config.DataCenterId)
        {
            return;
        }

        StartClient();
    }

    private static int DetectDataCenter()
    {
        var dcId = GameState.CurrentWorldData.DataCenter.ValueNullable?.RowId ?? 0;
        return dcId > 0 ? (int)dcId : 101;
    }

    private static string GetDataCenterName(int dcId) => dcId switch
    {
        101 => "陆行鸟",
        102 => "莫古力",
        103 => "猫小胖",
        104 => "豆豆柴",
        _ => $"大区{dcId}",
    };

    private void StartClient()
    {
        var source = new CancellationTokenSource();
        Cts = source;
        ConnectedDataCenter = Config.DataCenterId;
        NetworkTask = Task.Run(() => Client.RunAsync(Config.DataCenterId, source.Token));
    }

    private void StopClient()
    {
        var source = Cts;
        Cts = null;

        if (source is null)
        {
            return;
        }

        source.Cancel();
        source.Dispose();
        NetworkTask = null;
    }
}

