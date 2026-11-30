"""NSO Labour Force Survey fixture tables for the jobs marts tests (no network)."""

from __future__ import annotations

# 2567 Q3 .. 2569 Q3: nine quarters, the oldest outside the 8-quarter window.
QUARTERS = [(2567, 3), (2567, 4), (2568, 1), (2568, 2), (2568, 3), (2568, 4), (2569, 1), (2569, 2), (2569, 3)]
MANUFACTURING = "การผลิต"
PROFESSIONAL = "กิจกรรมทางวิชาชีพ วิทยาศาสตร์ และเทคนิค"
OTHER_SERVICES = "กิจกรรมบริการด้านอื่น ๆ"  # the wage table writes "อื่นๆ"
PADDING = ["การศึกษา", "การก่อสร้าง", "ข้อมูลข่าวสารและการสื่อสาร"]


def employment_csv() -> bytes:
    lines = ["year,quarter,region,industry,value,unit,source"]
    for k, (year, quarter) in enumerate(QUARTERS):
        for region in ("กรุงเทพมหานคร", "ภาคเหนือ"):
            for industry in [MANUFACTURING, PROFESSIONAL, OTHER_SERVICES, "ไม่ทราบ", *PADDING]:
                if industry == MANUFACTURING:
                    value = 999.0 if k == 0 else (100.0 if k <= 4 else 110.0)
                elif industry == PROFESSIONAL:
                    value = 50.0
                else:
                    value = 10.0
                lines.append(f'{year},"ไตรมาส {quarter}",{region},"{industry}",{value:.2f},พันคน,สำนักงานสถิติแห่งชาติ')
    return ("﻿﻿" + "\n".join(lines) + "\n").encode("utf-8")


def wages_csv(newest_national: bool = True) -> bytes:
    """``newest_national`` False: the newest quarter has regional rows only (as 2025 Q1-2026 Q2 did)."""
    lines = ["YEAR,QUARTER,REGION,INDUSTRY,VALUE,UNIT,SOURCE"]
    for k, (year, quarter) in enumerate(QUARTERS):
        national = "ทั่วราชอาณาจักร" if k == len(QUARTERS) - 1 else "ทั่วประเทศ"
        names = {
            MANUFACTURING: 99999.0 if k == 0 else 10000.0 + 2000.0 * max(k - 5, 0),
            PROFESSIONAL[:-1]: 30000.0,  # the NSO cut the name short
            "กิจกรรมบริการด้านอื่นๆ": 9000.0,
            **{name: 20000.0 for name in PADDING},
        }
        for industry, value in names.items():
            if newest_national or k < len(QUARTERS) - 1:
                lines.append(f'{year},"ไตรมาส {quarter}",{national},{industry},{value:.2f},บาท,สำนักงานสถิติแห่งชาติ')
            lines.append(f'{year},"ไตรมาส {quarter}",ภาคเหนือ,{industry},50000.00,บาท,สำนักงานสถิติแห่งชาติ')
        lines.append(f'{year},"ไตรมาส {quarter}",NOT IN CASE,{MANUFACTURING},77777.00,บาท,สำนักงานสถิติแห่งชาติ')
    return ("﻿" + "\n".join(lines) + "\n").encode("utf-8")


def fixture_fetch(calls: list[str] | None = None, *, newest_national: bool = True):
    tables = {"OS_02_0002_05": employment_csv(), "LFS_02_20545_18": wages_csv(newest_national)}

    def fetch(table: str) -> bytes:
        if calls is not None:
            calls.append(table)
        return tables[table]

    return fetch
