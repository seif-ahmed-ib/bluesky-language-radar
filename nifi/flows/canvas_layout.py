"""Stock NiFi canvas coordinates. Processor names and connection endpoints are stable."""

FUNNEL = "Funnel"
HOLD = "Hold for operator reconciliation"

POSITIONS = {
    "Genuine WebSocket": (0, 398),
    "Set approved genuine lane": (450, 398),
    "Mock WebSocket": (0, 590),
    "Set synthetic live lane": (450, 590),
    "Read complete manual ready files": (0, 782),
    "Set manual adapter lane": (450, 782),
    "Read staged minimized replay": (0, 1120),
    "Verify manifest and number replay lines": (450, 1120),
    "Pace recorded lines": (900, 1120),
    "Validate bytes and prepare typed fields": (900, 590),
    "Count received": (1350, 590),
    "Extract provider routing fields and language array": (1800, 590),
    "Filter non-post and non-create events": (2250, 590),
    "Set capture trial controls": (2700, 590),
    "Filter empty tags and select publish or capture": (3150, 590),
    "Keep only the I03 capture allowlist": (3150, 120),
    "Close a bounded JSONL batch": (2700, 120),
    "Seal capture and calculate digest": (2250, 120),
    "Write closed I03 JSONL": (1800, 120),
    "Release manifest after capture is written": (1350, 120),
    "Write compatible I03 manifest": (900, 120),
    "Lowercase tags and keep primary language codes": (3150, 1010),
    "Distinct tags, cap and private HMAC": (2700, 1010),
    "Detect duplicates by private scoped identity": (2250, 1010),
    "Select C02 topic and strip private routing metadata": (1800, 1010),
    "Count admitted": (1350, 1010),
    "Publish one C01 value with broker ACK": (1350, 1280),
    "Retry already admitted publication twice": (1800, 1280),
    "Count acknowledged": (1350, 1550),
    "Count duplicate": (2250, 1550),
    "Count filtered": (2700, 1550),
    "Count invalid": (3150, 1550),
    FUNNEL: (2150, 1800),
    "Release terminal manual claim": (1980, 1900),
    "Count source failure": (0, 1620),
    "Count publish failed": (450, 1620),
    "Count pending classification": (3150, 1900),
    "Count adapter failure": (3150, 2180),
    HOLD: (1800, 2380),
}

STAGES = (
    ("01  Live and manual ingress", 0, 315, 630, "#e5eef7"),
    ("02  Validate and filter", 900, 480, 890, "#e5eef7"),
    ("03  Normalize, deduplicate and publish", 1350, 885, 1130, "#e5eef7"),
    ("04  Terminal counters and manual cleanup", 1350, 1488, 1050, "#e8f1eb"),
    ("Recorded replay intake", 0, 1020, 660, "#eeeaf5"),
    ("Optional I03 capture (separate from publish)", 900, 20, 1190, "#eeeaf5"),
    ("Failures and operator Hold", 0, 1490, 680, "#f4ebe3"),
)

BENDS = {
    ("Genuine WebSocket", "Count source failure"): ((-78, 466), (-78, 1686)),
    ("Mock WebSocket", "Count source failure"): ((-40, 655), (-40, 1720)),
    ("Pace recorded lines", "Validate bytes and prepare typed fields"): ((1075, 855), (1075, 830)),
    ("Filter non-post and non-create events", "Count filtered"): ((2528, 792), (3080, 792), (3080, 1595)),
    ("Filter non-post and non-create events", "Count invalid"): ((2545, 760), (3560, 760), (3560, 1605)),
    ("Filter empty tags and select publish or capture", "Count filtered"): ((3115, 855), (3100, 1510)),
    ("Filter empty tags and select publish or capture", "Count pending classification"): ((3635, 675), (3635, 1975)),
    ("Extract provider routing fields and language array", "Count pending classification"): ((1975, 837), (3595, 837), (3595, 1880)),
    ("Detect duplicates by private scoped identity", "Count pending classification"): ((2440, 1380), (3565, 1380), (3565, 1940)),
    ("Publish one C01 value with broker ACK", "Retry already admitted publication twice"): ((1745, 1300),),
    ("Retry already admitted publication twice", "Publish one C01 value with broker ACK"): ((1745, 1425),),
    ("Retry already admitted publication twice", "Count publish failed"): ((1910, 1480), (820, 1480), (820, 1685)),
    ("Count acknowledged", FUNNEL): ((1515, 1760), (1945, 1760)),
    ("Count duplicate", FUNNEL): ((2350, 1760),),
    ("Count filtered", FUNNEL): ((2810, 1790), (2310, 1790)),
    ("Count invalid", FUNNEL): ((3300, 1830), (2320, 1830)),
    ("Count source failure", HOLD): ((180, 2320), (1780, 2320)),
    ("Count publish failed", HOLD): ((600, 2280), (1835, 2280)),
    ("Count pending classification", HOLD): ((3065, 2095), (2890, 2095), (2890, 2320)),
    ("Count adapter failure", HOLD): ((2940, 2370), (2030, 2370)),
    ("Verify manifest and number replay lines", "Count adapter failure"): ((620, 1330), (860, 1330), (860, 2120), (3070, 2120)),
    ("Pace recorded lines", "Count adapter failure"): ((1070, 1460), (1090, 2145), (3050, 2145)),
    ("Validate bytes and prepare typed fields", "Count adapter failure"): ((1290, 740), (1290, 2170), (3020, 2170)),
    ("Distinct tags, cap and private HMAC", "Count adapter failure"): ((2830, 1260), (3090, 1490), (3090, 2200)),
    ("Release terminal manual claim", "Count adapter failure"): ((2150, 2080), (2980, 2210)),
}

# Capture errors run outside their success path, then down the right edge.
for index, name in enumerate((
    "Keep only the I03 capture allowlist", "Close a bounded JSONL batch",
    "Seal capture and calculate digest", "Write closed I03 JSONL",
    "Release manifest after capture is written", "Write compatible I03 manifest",
)):
    x, _ = POSITIONS[name]
    y = 315 + 22 * index
    rail = 3680 + 20 * index
    BENDS[name, "Count adapter failure"] = ((x + 175, y), (rail, y), (rail, 2210 + 10 * index))


def point(coordinates):
    x, y = coordinates
    # Stock queue labels extend wider than the unscaled gap between processors.
    return {"x": round(x * 1.3), "y": y}


def stage_labels():
    for name, x, y, width, color in STAGES:
        yield {"label": name, "position": point((x, y)), "width": width, "height": 52,
               "style": {"background-color": color, "font-size": "26px"}}
