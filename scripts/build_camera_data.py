#!/usr/bin/env python3
"""Build Tecam's public speed-camera dataset from data.go.kr (no API key needed).

Output (in --out):
  national-cameras.csvgz   gzipped UTF-8 CSV, same columns as the bundled Tecam seed
                           plus two trailing columns: 카메라구분, 데이터출처
  cameras-manifest.json    version, checksums, counts

Only public data is handled here.
"""
import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter

BASE = "https://www.data.go.kr"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
KST = dt.timezone(dt.timedelta(hours=9))

NATIONAL_PK = "15028200"
# Regional mobile-booth (이동식/이동형) datasets published as plain CSV files.
MOBILE_SOURCES = [
    {"pk": "15141314", "key": "chungbuk-police-mobile", "label": "경찰청 충청북도경찰청_이동식 단속 카메라 설치장소",
     "province": "충청북도", "prefix": "MOB-CB"},
    {"pk": "15141086", "key": "jeju-police-mobile", "label": "경찰청 제주특별자치도경찰청_이동식단속부스 현황",
     "province": "제주특별자치도", "prefix": "MOB-JJ"},
    {"pk": "15049820", "key": "nonsan-mobile", "label": "충청남도 논산시_이동형무인단속카메라 현황",
     "province": "충청남도", "prefix": "MOB-NS"},
]
HIGHWAY_SECTION_PK = "15104214"  # 한국도로공사_구간단속현황: no coordinates, used only for coverage stats.

SEED_COLUMNS = [
    "무인교통단속카메라관리번호", "시도명", "시군구명", "도로종류", "도로노선번호", "도로노선명", "도로노선방향",
    "위도", "경도", "설치장소", "단속구분", "제한속도", "단속구간위치구분", "과속단속구간길이", "보호구역구분", "데이터기준일자",
]
EXTRA_COLUMNS = ["카메라구분", "데이터출처"]
NATIONAL_CODES = {
    "무인교통단속카메라관리번호": "MNLSS_REGLT_CAMERA_MANAGE_NO", "시도명": "CTPRVN_NM", "시군구명": "SIGNGU_NM",
    "도로종류": "ROAD_KND", "도로노선번호": "ROAD_ROUTE_NO", "도로노선명": "ROAD_ROUTE_NM", "도로노선방향": "ROAD_ROUTE_DRC",
    "소재지도로명주소": "RDNMADR", "소재지지번주소": "LNMADR", "위도": "LATITUDE", "경도": "LONGITUDE", "설치장소": "ITLPC",
    "단속구분": "REGLT_SE", "제한속도": "LMTT_VE", "단속구간위치구분": "REGLT_SCTN_LC_SE",
    "과속단속구간길이": "OVRSPD_REGLT_SCTN_LT", "보호구역구분": "PRTCAREA_TYPE", "설치연도": "INSTALLATION_YEAR",
    "관리기관명": "INSTITUTION_NM", "관리기관전화번호": "PHONE_NUMBER", "데이터기준일자": "REFERENCE_DATE",
}


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def fetch(url, data=None, tries=6):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers={
                "User-Agent": UA, "Referer": BASE + "/", "Accept-Language": "ko,en;q=0.8"})
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read()
        except Exception as e:  # data.go.kr drops connections intermittently
            last = e
            log(f"retry {i + 1} {url[:90]}: {e}")
            time.sleep(2 + 2 * i)
    raise RuntimeError(f"failed to fetch {url}: {last}")


def decode_csv(raw):
    for enc in ("utf-8-sig", "cp949"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("cp949", errors="replace")


def in_korea(lat, lon):
    return 33.0 <= lat <= 39.0 and 124.0 <= lon <= 132.0


def to_float(s):
    try:
        return float(str(s).strip())
    except (TypeError, ValueError):
        return None


def norm_code(s):
    s = (s or "").strip()
    return s.lstrip("0") or ("0" if s else "")


# ---------------------------------------------------------------- national
def fetch_national():
    header = json.loads(fetch(f"{BASE}/download/columList.json?pk={NATIONAL_PK}&ext=CSV"))
    table = header["tableVO"]
    total = int(header["totalCount"])
    cols = table["colNmList"]
    per = 10000
    records = []
    page = 1
    while len(records) < total:
        q = [("publicDataPk", NATIONAL_PK), ("svcTableNm", table["svcTableNm"]), ("totalCount", str(total)),
             ("perPage", str(per)), ("page", str(page))] + [("colNmList", c) for c in cols]
        chunk = json.loads(fetch(f"{BASE}/download/standard.json?" + urllib.parse.urlencode(q)))
        if not chunk:
            break
        records.extend(chunk)
        page += 1
    if len(records) < total:
        raise RuntimeError(f"national dataset incomplete: {len(records)} of {total}")
    log(f"national rows: {len(records)} (portal totalCount {total})")
    return records


# ---------------------------------------------------------------- file datasets
def fetch_file_dataset(pk):
    page = fetch(f"{BASE}/data/{pk}/fileData.do").decode("utf-8", errors="replace")
    m = re.search(r"fn_fileDataDown\('" + pk + r"',\s*'([^']+)'", page)
    if not m:
        raise RuntimeError(f"could not find detail pk for {pk}")
    detail = m.group(1)
    title = re.search(r"<title>(.*?)</title>", page, re.S)
    meta = json.loads(fetch(f"{BASE}/tcs/dss/selectFileDataDownload.do", data=urllib.parse.urlencode({
        "publicDataPk": pk, "publicDataDetailPk": detail, "atchFileId": "", "fileDetailSn": "1",
        "publicDataTyCode": "PR0051"}).encode()))
    if not meta.get("status"):
        raise RuntimeError(f"download metadata refused for {pk}: {meta.get('error')}")
    raw = fetch(f"{BASE}/cmm/cmm/fileDownload.do?atchFileId={meta['atchFileId']}&fileDetailSn={meta['fileDetailSn']}")
    info = meta.get("dataSetFileDetailInfo") or {}
    name = info.get("dataNm") or (title.group(1).strip() if title else pk)
    rows = list(csv.DictReader(io.StringIO(decode_csv(raw))))
    rows = [{(k or "").strip(): (v or "").strip() for k, v in r.items()} for r in rows]
    log(f"{pk} {name}: {len(rows)} rows; columns {list(rows[0].keys()) if rows else []}")
    return name, rows


def pick(row, *names):
    for n in names:
        if n in row and row[n] != "":
            return row[n]
    # tolerate spacing differences in headers
    squashed = {k.replace(" ", ""): v for k, v in row.items()}
    for n in names:
        v = squashed.get(n.replace(" ", ""))
        if v:
            return v
    return ""


def normalize_mobile(src, name, rows):
    out = []
    seen = set()
    ref = ""
    m = re.search(r"(20\d{2})(\d{2})(\d{2})", name or "")
    if m:
        ref = f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    for i, r in enumerate(rows, 1):
        lat = to_float(pick(r, "위도", "latitude", "lat"))
        lon = to_float(pick(r, "경도", "longitude", "lon"))
        if lat is None or lon is None:
            continue
        if not in_korea(lat, lon) and in_korea(lon, lat):
            lat, lon = lon, lat
        if not in_korea(lat, lon):
            continue
        place = pick(r, "설치장소", "위치", "주소", "소재지")
        road = pick(r, "도로구분")
        station = pick(r, "경찰서", "관할", "설치주체")
        limit = pick(r, "제한속도")
        zone = ""
        if "스쿨존" in road or "어린이" in road:
            zone = "2"
        elif "실버" in road or "노인" in road:
            zone = "1"
        desc = place
        direction = pick(r, "방면")
        if direction and "→" in direction and "→" not in place:
            desc = f"{place}({direction})" if place else direction
        key = (round(lat, 5), round(lon, 5), place)
        if key in seen:
            continue
        seen.add(key)
        city = station
        out.append({
            "무인교통단속카메라관리번호": f"{src['prefix']}-{i:04d}",
            "시도명": src["province"],
            "시군구명": city or station,
            "도로종류": "",
            "도로노선번호": "",
            "도로노선명": "",
            "도로노선방향": "",
            "위도": f"{lat:.7f}".rstrip("0").rstrip("."),
            "경도": f"{lon:.7f}".rstrip("0").rstrip("."),
            "설치장소": desc,
            "단속구분": "1",
            "제한속도": limit,
            "단속구간위치구분": "",
            "과속단속구간길이": "",
            "보호구역구분": zone,
            "데이터기준일자": ref,
            "카메라구분": "이동식",
            "데이터출처": src["key"],
        })
    return out


def main():
    out_dir = sys.argv[1] if len(sys.argv) > 1 else "out"
    os.makedirs(out_dir, exist_ok=True)
    now = dt.datetime.now(KST)

    national = fetch_national()
    rows = []
    parking = 0
    for r in national:
        codes = {norm_code(c) for c in re.split(r"[+,/]", r.get("REGLT_SE") or "")}
        if codes == {"4"}:  # illegal-parking enforcement only: not a speed/signal camera
            parking += 1
            continue
        row = {c: (r.get(NATIONAL_CODES[c]) or "").strip() for c in SEED_COLUMNS}
        row["카메라구분"] = "고정"
        row["데이터출처"] = "national-standard"
        rows.append(row)
    national_rows = len(rows)
    if national_rows < 20000:
        raise RuntimeError(f"national rows suspiciously low: {national_rows}")

    section_rows = sum(1 for r in rows if norm_code(r["단속구간위치구분"]) in ("1", "2")
                       or ("구간" in r["설치장소"] and ("시점" in r["설치장소"] or "종점" in r["설치장소"])))
    expressway_section_rows = sum(1 for r in rows if "고속" in r["도로종류"] and (
        norm_code(r["단속구간위치구분"]) in ("1", "2") or "시점" in r["설치장소"] or "종점" in r["설치장소"]))

    sources = {"national-standard": {"id": NATIONAL_PK, "name": "전국무인교통단속카메라표준데이터",
                                     "rows": national_rows, "excludedParkingOnlyRows": parking,
                                     "latestReferenceDate": max((r["데이터기준일자"] for r in rows), default=""),
                                     "status": "ok"}}
    mobile_total = 0
    for src in MOBILE_SOURCES:
        try:
            name, raw_rows = fetch_file_dataset(src["pk"])
            mob = normalize_mobile(src, name, raw_rows)
            if not mob:
                raise RuntimeError("no usable rows")
            rows.extend(mob)
            mobile_total += len(mob)
            sources[src["key"]] = {"id": src["pk"], "name": name, "rows": len(mob), "sourceRows": len(raw_rows),
                                   "status": "ok"}
        except Exception as e:
            log(f"mobile source {src['pk']} failed: {e}")
            sources[src["key"]] = {"id": src["pk"], "name": src["label"], "rows": 0, "status": f"failed: {e}"}

    highway = {"id": HIGHWAY_SECTION_PK, "name": "한국도로공사_구간단속현황"}
    try:
        name, hrows = fetch_file_dataset(HIGHWAY_SECTION_PK)
        cols = list(hrows[0].keys()) if hrows else []
        has_coords = any("위도" in c or "경도" in c or "LAT" in c.upper() for c in cols)
        highway.update({"name": name, "rows": len(hrows), "columns": cols, "hasCoordinates": has_coords,
                        "status": "ok",
                        "note": "Listed by route and km post without coordinates; not merged as points. "
                                "Expressway section cameras with coordinates come from the national standard dataset."})
    except Exception as e:
        highway.update({"status": f"failed: {e}"})

    failed = [k for k, v in sources.items() if v["status"] != "ok"]
    if failed:
        raise RuntimeError(f"sources failed, refusing to publish a partial dataset: {failed}")

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=SEED_COLUMNS + EXTRA_COLUMNS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    csv_bytes = buf.getvalue().encode("utf-8")
    gz = gzip.compress(csv_bytes, compresslevel=9, mtime=0)
    content_sha = hashlib.sha256(csv_bytes).hexdigest()
    version = content_sha[:12]  # changes only when the data changes

    with open(os.path.join(out_dir, "national-cameras.csvgz"), "wb") as f:
        f.write(gz)
    manifest = {
        "version": version,
        "updatedAt": now.isoformat(timespec="seconds"),
        "sha256": hashlib.sha256(gz).hexdigest(),
        "csvSha256": content_sha,
        "sizeBytes": len(gz),
        "totalCount": len(rows),
        "fixedCount": national_rows,
        "sectionRowCount": section_rows,
        "expresswaySectionRowCount": expressway_section_rows,
        "mobileCount": mobile_total,
        "countsBySource": {k: v.get("rows", 0) for k, v in sources.items()},
        "sources": sources,
        "highwaySectionReference": highway,
        "columns": SEED_COLUMNS + EXTRA_COLUMNS,
        "format": "gzip CSV (UTF-8). First 16 columns are identical to the bundled 전국무인교통단속카메라표준데이터 seed; "
                  "카메라구분 is 고정 or 이동식; 데이터출처 names the source dataset.",
        "downloadUrl": "https://github.com/tifoden/tecam-releases/releases/download/camera-data-latest/national-cameras.csvgz",
        "manifestUrl": "https://github.com/tifoden/tecam-releases/releases/download/camera-data-latest/cameras-manifest.json",
    }
    with open(os.path.join(out_dir, "cameras-manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
        f.write("\n")
    log(json.dumps({k: manifest[k] for k in ("version", "totalCount", "fixedCount", "sectionRowCount",
                                              "expresswaySectionRowCount", "mobileCount", "countsBySource")},
                   ensure_ascii=False))


if __name__ == "__main__":
    main()
