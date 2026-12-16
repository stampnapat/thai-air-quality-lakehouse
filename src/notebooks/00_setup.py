# Databricks notebook source
# ขั้นที่ 1: สร้าง catalog, schema และ volume ก่อน ไม่ขึ้นกับเว็บภายนอก
dbutils.widgets.text("catalog", "air_quality")  # job parameter; dev target uses air_quality_dev
CATALOG = dbutils.widgets.get("catalog")

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
except Exception as e:
    # ไม่สลับไปใช้ catalog อื่นเงียบๆ: job อื่นทุกตัวอ่าน catalog นี้ ถ้าไม่มีจะพังทีหลังแบบงงๆ
    raise RuntimeError(
        f"สร้าง catalog '{CATALOG}' ไม่ได้ ให้ admin สร้างให้ หรือตั้ง var.catalog ใน databricks.yml "
        f"เป็น catalog ที่มีสิทธิ์ แล้วรันใหม่: {str(e)[:200]}") from e

for schema in ["raw", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.raw.landing")

test_path = f"/Volumes/{CATALOG}/raw/landing/_test.txt"
dbutils.fs.put(test_path, "hello air quality", overwrite=True)
print("เขียนไฟล์ได้:", dbutils.fs.head(test_path))
dbutils.fs.rm(test_path)

print("ใช้ catalog:", CATALOG)
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# ขั้นที่ 2: ลองเรียก Air4Thai (แค่ตรวจการเชื่อมต่อ ไม่บังคับ)
# ถ้าล้ม catalog ก็ถูกสร้างไปแล้ว ส่วน ingest รายชั่วโมง (01) มี retry ของตัวเอง
import hashlib, ssl, certifi, requests, tempfile, os

# ใบรับรองตัวกลางของ Let's Encrypt ที่เซิร์ฟเวอร์ Air4Thai ไม่ได้ส่งมา
# ตรวจลายนิ้วมือ (SHA-256) ก่อนใช้ เพื่อกันใบรับรองปลอม
# มีครบ YR1-YR3 เพราะ Let's Encrypt สุ่มเลือกตัวที่ใช้เซ็นทุกครั้งที่ต่ออายุ
INTERMEDIATES = {
    "http://yr1.i.lencr.org/": "13949634d99cd6fd6aa80bc034fefacceb1969feef986586713ecdbb05758d3f",
    "http://yr2.i.lencr.org/": "238b85a0099c65b970477d5724f1a1d475ce5058cffe4efa8733899bdb863c47",
    "http://yr3.i.lencr.org/": "35500cb63b8d9769528d65d87220f51c069807a595acbf2fb6eca38fbe0a4bd2",
    "http://yr.i.lencr.org/":  "072639d0b140d5bffae16ad9c3f6cc6086040621f51ee61a6d46a8915c07cf76",
}

try:
    pems = []
    for cert_url, expected in INTERMEDIATES.items():
        resp = requests.get(cert_url, timeout=30)
        resp.raise_for_status()
        der = resp.content
        if hashlib.sha256(der).hexdigest() != expected:
            raise ValueError(f"ลายนิ้วมือไม่ตรง: {cert_url}")
        pems.append(ssl.DER_cert_to_PEM_cert(der))

    bundle_path = os.path.join(tempfile.gettempdir(), "air4thai_ca_bundle.pem")
    with open(certifi.where()) as f:
        base = f.read()
    with open(bundle_path, "w") as f:
        f.write(base + "\n" + "\n".join(pems))

    url = "https://air4thai.pcd.go.th/services/getNewAQI_JSON.php"
    r = requests.get(url, timeout=30, verify=bundle_path)
    r.raise_for_status()
    data = r.json()
    print("สถานะ:", r.status_code)
    print("จำนวนสถานี:", len(data["stations"]))
    print("ตัวอย่าง:", data["stations"][0]["nameTH"], data["stations"][0]["AQILast"]["PM25"])
except Exception as e:
    print("คำเตือน: เรียก Air4Thai ไม่สำเร็จ (setup เสร็จแล้ว ตรวจ ingest อีกครั้งภายหลัง):",
          type(e).__name__, str(e)[:200])
