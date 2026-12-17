"""
cli_text.py — the words on scrap_agent.py's "choose a task" screen
══════════════════════════════════════════════════════════════════════

Data only.  STEPS in scrap_agent.py says which actions a platform has; this file
says what to call each one and describes it in ONE line for THAT platform
(STEPS[n]["desc"] mixes every platform in one block — kept there as reference).

Adding a platform:  PLATFORM_MENU and STEPS in scrap_agent.py, then one line per
action below.  A missing line is not an error: the task is listed without a
description (and with the generic name).
"""

from typing import Dict, List, Optional, Tuple

# Screen sections: (heading, actions in it)
GROUPS: List[Tuple[str, Tuple[int, ...]]] = [
    ("เตรียมการ",           (0,)),
    ("เก็บรายการ",          (1, 2, 6)),
    ("ดึงรายละเอียดเพิ่ม",    (3, 4, 5)),
    ("เทรนด์",              (7, 8, 9)),
]

# Shown under the "ดึงรายละเอียดเพิ่ม" heading
DETAIL_GROUP_HINT = "ใช้ผลจากงานก่อนหน้าในรอบเดียวกัน หรือวางลิงก์ / เลือกไฟล์เอง"

# Generic task names; NAME_OVERRIDES is per (action, platform)
NAMES: Dict[int, str] = {
    0: "ล็อกอิน / ต่ออายุ",
    1: "ค้นด้วยคำค้น",
    2: "เก็บสินค้าตามแบรนด์",
    3: "รายละเอียดสินค้า",
    4: "รีวิว พร้อมข้อความ",
    5: "รีวิว แยกตามดาว",
    6: "เก็บสินค้าตามหมวด",
    7: "โฆษณายอดนิยม",
    8: "แฮชแท็กยอดนิยม",
    9: "วิดีโอยอดนิยม",
}

NAME_OVERRIDES: Dict[Tuple[int, str], str] = {
    (0, "amazon_uk"):    "ตั้งรหัสไปรษณีย์ UK",
    (0, "tiktok_topads"): "ล็อกอิน TikTok",
    (1, "lemon8"):       "ดูกระแสแบรนด์ / คำค้น",
    (2, "shopee"):       "เก็บสินค้าทั้งร้าน",
    (2, "lazada"):       "เก็บสินค้าทั้งร้าน",
    (2, "pinduoduo"):    "เก็บสินค้าทั้งร้าน",
    (3, "lemon8"):       "รายละเอียดโพสต์",
    (4, "lemon8"):       "คอมเมนต์ของโพสต์",
    (6, "lemon8"):       "โพสต์จากฟีด",
}

# One line per (action, platform)
DESC: Dict[int, Dict[str, str]] = {
    0: {
        "shopee":        "ทำครั้งแรก หรือเมื่อหลุด · ระบบจำการล็อกอินไว้ให้",
        "lazada":        "ทำครั้งแรก หรือเมื่อหลุด · ระบบจำการล็อกอินไว้ให้",
        "pinduoduo":     "ทำครั้งแรก หรือเมื่อหลุด · ระบบจำการล็อกอินไว้ให้",
        "taobao":        "ทำครั้งแรก หรือเมื่อหลุด · ระบบจำการล็อกอินไว้ให้",
        "amazon_uk":     "ไม่ต้องล็อกอิน · ทำครั้งแรกเพื่อให้ราคา/สต็อกเป็นของ UK",
        "tiktok_topads": "บัญชี TikTok ใดก็ได้ (ไม่ล็อกอินจะเห็นแค่ 3 โฆษณา)",
    },
    1: {
        "shopee":      "ได้รายการสินค้าจากผลการค้นหา",
        "lazada":      "ได้รายการสินค้าจากผลการค้นหา",
        "watsons":     "ค้นด้วยแบรนด์/คำค้น · ได้รายละเอียดครบในรอบเดียว",
        "konvy":       "คำค้น = ชื่อแบรนด์/สินค้า · ได้รายละเอียดครบ · มีโหมดทุกแบรนด์",
        "pinduoduo":   "ได้รายการสินค้า (ยังไม่มีรายละเอียด) · ต้องล็อกอินไว้ก่อน",
        "taobao":      "ได้รายการพร้อมยอดขาย (X人付款) · รายละเอียดอยู่ข้อ 3",
        "tesco":       "คำค้น หรือลิงก์ค้นหา/หมวด · ราคา Clubcard, GTIN, เรตติ้ง",
        "amazon_uk":   "คำค้น หรือลิงก์ค้นหา · ราคา เรตติ้ง ยอดซื้อเดือนที่แล้ว",
        "multybeauty": "คำค้นตรงกับชื่อสินค้า (ส่วนมากเป็นอังกฤษ)",
        "lemon8":      "ยอดวิวแฮชแท็ก + โพสต์ล่าสุด จากชื่อที่พิมพ์ หรือ brand_master.xlsx",
        "pchome":      "คำค้นจีน/อังกฤษ · มีเรตติ้งและจำนวนรีวิว ไม่มียอดขาย",
    },
    2: {
        "shopee":      "วางลิงก์ร้าน → ได้สินค้าทุกชิ้นของร้าน",
        "lazada":      "วางลิงก์ร้าน → ได้สินค้าทุกชิ้นของร้าน",
        "watsons":     "ระบุแบรนด์ หรือทุกแบรนด์ (~755) · ได้รายละเอียดครบ",
        "pinduoduo":   "ระบุ mall_id หรือลิงก์ร้าน · ใช้การล็อกอินที่จำไว้",
        "superdrug":   "ลิงก์/ชื่อแบรนด์/หมวด · ราคา EAN เรตติ้ง สต็อก (เร็ว)",
        "multybeauty": "ALL = ทั้งร้าน (~2,700 ชิ้น) หรือระบุแบรนด์",
        "pchome":      "ชื่อแบรนด์ (ค้นเหมือนคำค้น) · มีคอลัมน์บอกว่าชื่อสินค้ามีแบรนด์นั้นไหม",
        "namshi":      "หน้าแบรนด์ เช่น skin1004 · หน้าละไม่เกิน 500 ชิ้น",
        "trendyol":    "หน้าแบรนด์ในหมวด (…-x-b<id>-c<id>) · ได้ยอดสั่งซื้อ",
        "noon":        "ชื่อแบรนด์ เช่น cerave · ไม่เกิน 2,500 ชิ้นต่อแบรนด์",
    },
    3: {
        "shopee":      "สเปกและคำอธิบายของแต่ละชิ้น",
        "lazada":      "สเปกและคำอธิบายของแต่ละชิ้น",
        "konvy":       "ข้อ 1 ได้รายละเอียดแล้ว · ใช้เมื่อเก็บซ้ำ หรือเติมให้ผลที่มีแต่รายการ",
        "pinduoduo":   "รายละเอียดของแต่ละชิ้น",
        "taobao":      "แบรนด์ ปริมาณ SPF เลข 备案 SKU · เฉพาะขายดี ~40 หน้า/วัน",
        "superdrug":   "ส่วนผสม วิธีใช้ คุณสมบัติ สต็อก รูปภาพ",
        "tesco":       "ส่วนผสม ขนาดแพ็ก วิธีใช้ คำโฆษณา รูปภาพ",
        "amazon_uk":   "BSR จุดเด่น ส่วนผสม กราฟดาว ตารางข้อมูล",
        "multybeauty": "หมวดย่อย คำอธิบาย ทุกสี/ขนาดพร้อมราคาและสต็อก (~1.5 วินาที/ชิ้น)",
        "lemon8":      "ข้อความเต็ม แฮชแท็ก วิว/ไลก์/เซฟ อ่านข้อความจากรูป (~2 วินาที/โพสต์)",
        "pchome":      "แบรนด์ คำอธิบาย สเปก เรตติ้ง สต็อก รูปภาพ",
        "namshi":      "แบรนด์ SKU ราคา เรตติ้ง ยอดขายล่าสุด คำอธิบาย",
        "trendyol":    "ผู้ขาย บาร์โค้ด ยอดสั่ง 3 วัน ตะกร้า/ถูกใจ/ยอดเข้าชม หมวด",
        "noon":        "ผู้ขายและเรตติ้ง สเปก คำอธิบาย รูปภาพ",
    },
    4: {
        "shopee":      "เร็ว · ได้สูงสุดราว 3,000 รีวิว",
        "lazada":      "ตัวเก็บรีวิวมาตรฐาน",
        "watsons":     "ความเห็นลูกค้าทั้งหมด (เปิดทีละหน้า)",
        "konvy":       "ต้องมี product_id จากข้อ 1 หรือ 3 ก่อน",
        "pinduoduo":   "เลื่อนอ่านรีวิว (จำกัดจำนวนต่อสินค้า)",
        "superdrug":   "จาก PowerReviews เรียงใหม่สุดก่อน (จำกัดต่อสินค้า)",
        "tesco":       "กด 'แสดงรีวิวเพิ่ม' ทีละ 10 (จำกัดต่อสินค้า · ช้า)",
        "amazon_uk":   "เฉพาะรีวิวในหน้าสินค้า (~8–13) · ไม่ต้องล็อกอิน",
        "multybeauty": "รีวิวมีน้อย · สินค้าที่ไม่มีเรตติ้งจะถูกข้าม",
        "lemon8":      "ข้อความ ไลก์ เวลา คนคอมเมนต์ และการตอบกลับ · ข้ามโพสต์ที่ไม่มีคอมเมนต์",
        "pchome":      "เฉพาะรีวิวในหน้าสินค้า (ไม่เกิน 10 ต่อสินค้า)",
        "trendyol":    "รีวิวแรก ๆ ในหน้าสินค้า (ไม่เกิน 20 · ภาษาตุรกี)",
        "noon":        "เฉพาะรีวิวในหน้าสินค้า (ไม่เกิน 5 ต่อสินค้า)",
    },
    5: {
        "shopee":      "ช้ากว่า แต่ครบกว่าข้อ 4",
        "lazada":      "ช้ากว่า แต่ครบกว่าข้อ 4",
    },
    6: {
        "pinduoduo":   "美妆 = ทุกหมวดย่อย · 美妆/面膜 = หมวดเดียว",
        "amazon_uk":   "วางลิงก์หมวด → สินค้าอันดับต้นของหมวดและหมวดย่อย (ไม่ใช่ทุกชิ้น)",
        "multybeauty": "ALL = ทุกหมวดย่อย · เรียงตามขายดี",
        "lemon8":      "โพสต์จากแท็บฟีด เช่น บิวตี้ · กำหนดจำนวนโพสต์เอง",
        "namshi":      "รหัสหมวด เช่น women-beauty-skincare · ALL = ทั้งเว็บ (หลายชั่วโมง)",
        "trendyol":    "kozmetik / cilt-bakimi หรือลิงก์หมวด · BEAUTY/ALL = กวาดหลายหมวด",
        "noon":        "skincare / makeup … หรือพาธหมวด · ไม่มีตัวเลขยอดขาย",
    },
    7: {"tiktok_topads": "ทุกโฆษณาในลิสต์ตามประเทศ/ช่วงเวลา (7, 30, 180 วัน) แยกอุตสาหกรรมได้"},
    8: {"tiktok_topads": "Top 100 แฮชแท็กตามประเทศ/ช่วงเวลา (7, 30, 90 วัน)"},
    9: {"tiktok_topads": "Top 100 วิดีโอ (US/JP/VN/TH/ID) · 7 หรือ 30 วัน"},
}

# Ready-made combinations: platforms whose action 2 hands its result straight to action 3
RECIPE_KEY = "A"
_SHOP_BASED = {"shopee", "lazada", "pinduoduo"}
_RECIPE_PLATFORMS = _SHOP_BASED | {"superdrug", "multybeauty", "pchome", "namshi", "trendyol", "noon"}


def action_name(action: int, platform: str, fallback: str = "") -> str:
    return NAME_OVERRIDES.get((action, platform)) or NAMES.get(action) or fallback


def action_desc(action: int, platform: str) -> str:
    return DESC.get(action, {}).get(platform, "")


def recipe(platform: str) -> Optional[Tuple[str, Tuple[int, ...], str]]:
    """(label, actions, description) of the ready-made set for a platform, or None."""
    if platform not in _RECIPE_PLATFORMS:
        return None
    label = "ร้านค้า + รายละเอียด" if platform in _SHOP_BASED else "แบรนด์ + รายละเอียด"
    return label, (2, 3), "= ข้อ 2 แล้วต่อด้วยข้อ 3 โดยอัตโนมัติ"
