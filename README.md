# Web Scraping — E-Commerce Scrapers

ชุด scraper สำหรับเก็บข้อมูลสินค้า / รายละเอียด / รีวิว จากแพลตฟอร์ม e-commerce
ไทย จีน และ UK โดยใช้ [CloakBrowser](https://pypi.org/project/cloakbrowser/)
มี `scrap_agent.py` เป็นตัวควบคุมหลัก (เมนูแบบ interactive)

| ภูมิภาค | แพลตฟอร์ม | โมดูล |
|---|---|---|
| ไทย | Shopee | `scrapers/cloak_shopee_AI_bot.py` |
| ไทย | Lazada | `scrapers/cloak_lazada.py` |
| ไทย | Watsons | `scrapers/cloak_watsons.py` |
| ไทย | Konvy | `scrapers/cloak_konvy.py` |
| ไทย | MULTY Beauty (multybeauty.com) | `scrapers/cloak_multybeauty.py` |
| ไทย | Lemon8 (โพสต์ใน feed บิวตี้ ฯลฯ) | `scrapers/cloak_lemon8.py` |
| ไต้หวัน | PChome 24h (24h.pchome.com.tw) | `scrapers/cloak_pchome.py` |
| UAE | Namshi (namshi.com) | `scrapers/cloak_namshi.py` |
| UAE | Noon (noon.com) | `scrapers/cloak_noon.py` |
| ตุรกี | Trendyol (trendyol.com) | `scrapers/cloak_trendyol.py` |
| จีน | Pinduoduo | `scrapers/cloak_pinduoduo.py` |
| จีน | Taobao | `scrapers/cloak_taobao.py` |
| UK | Superdrug | `scrapers/cloak_superdrug.py` |
| UK | Tesco | `scrapers/cloak_tesco.py` |
| UK | Amazon UK | `scrapers/cloak_amazon_uk.py` |
| ทุกประเทศ (ค่าเริ่มต้น TH) | TikTok Top Ads (Creative Center) | `scrapers/cloak_tiktok_topads.py` |
| ทุกประเทศ (ค่าเริ่มต้น TH) | TikTok Hashtag ยอดนิยม (Trends) | `scrapers/cloak_tiktok_hashtags.py` |
| US / JP / VN / TH / ID | TikTok วิดีโอยอดนิยม (Trends) | `scrapers/cloak_tiktok_videos.py` |

## โครงสร้างโปรเจกต์

```
Web_Scraping/
├── scrap_agent.py          # ตัวควบคุมหลัก — เลือกแพลตฟอร์ม + action จากเมนู
├── scrapers/               # scraper แยกตามแพลตฟอร์ม (cloak_<site>.py)
├── scripts/                # สคริปต์ batch สำหรับงานเฉพาะ
│   ├── scrape_brand_search.py     # ค้นหาตามรายชื่อแบรนด์ (Shopee/Lazada/Konvy)
│   ├── scrape_category_search.py  # ค้นหาตามหมวดสินค้า (Shopee/Lazada/Konvy)
│   ├── scrape_target_skus.py      # ดึง detail + รีวิวจากไฟล์ target SKUs
│   ├── scrape_lemon8_search.py    # ดึงโพสต์ Lemon8 + คอมเมนต์ตาม keyword
│   └── lemon8_scraper.py          # parser โพสต์ Lemon8 (ใช้เดี่ยว ๆ ได้)
├── notebooks/              # Jupyter notebook (Konvy)
├── data/                   # ข้อมูลตอนรัน — ไม่ขึ้น git (ดู .gitignore)
│   ├── <site>/browser_session | my_session   # โปรไฟล์เบราว์เซอร์ (cookies/login)
│   ├── <site>/collected_data/                # ผลลัพธ์ .xlsx (+ temp/ checkpoint)
│   ├── <site>/log/                           # log, HTML/screenshot ตอนเจอ captcha
│   └── combined_output/                      # ไฟล์รวมจาก scrap_agent.py
├── requirements.txt
└── .env.example
```

โฟลเดอร์ใน `data/` สร้างให้อัตโนมัติตอนรันครั้งแรก

## ติดตั้ง

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env      # แล้วใส่ OPEN_ROUTER_API
```

## วิธีใช้

**ต้องรันจากโฟลเดอร์ root ของโปรเจกต์เสมอ** (path ทั้งหมดอ้างอิงจาก
current directory เช่น `./data/shopee/...`)

```bash
python scrap_agent.py
```

เลือก Auto (A) เพื่ออ่าน URL จากไฟล์ memory JSON หรือ Manual (M) เพื่อพิมพ์ URL
เอง — รายละเอียด action ของแต่ละแพลตฟอร์มอยู่ใน docstring ด้านบนของ
`scrap_agent.py`

เมนูเลือกแพลตฟอร์มในโหมด Manual แบ่งเป็นโซน/ประเทศ (ไทย, จีน/ไต้หวัน, UK,
ตะวันออกกลาง/ตุรกี, โซเชียล) เลขหน้าชื่อแพลตฟอร์มคงเดิมทุกครั้งแม้ย้ายโซน —
เพิ่มแพลตฟอร์มใหม่ได้ที่ `PLATFORM_MENU` ใน `scrap_agent.py` ที่เดียว

สคริปต์ batch:

```bash
python scripts/scrape_brand_search.py --platforms shopee,lazada
python scripts/scrape_category_search.py --categories shampoo,conditioner
python scripts/scrape_target_skus.py "path\to\dd_target_skus_REVISED.xlsx"
python scripts/scrape_lemon8_search.py --keyword "..." --urls-file urls.txt
```

### หมายเหตุ

- Pinduoduo / Taobao ต้อง login ก่อน (action 0) — session จะเก็บไว้ใน
  `data/<site>/my_session`
- Amazon UK ต้องรัน action 0 หนึ่งครั้งเพื่อตั้ง postcode UK
- TikTok Top Ads: Manual → `10` → action 0 (login บัญชี TikTok ครั้งแรก — ถ้าไม่ login
  เห็นแค่ 3 โฆษณา) แล้ว action 7 เลือกประเทศ / ช่วงเวลา (7, 30, 180 วัน) / การเรียงลำดับ /
  อุตสาหกรรม (เช่น `Beauty & Personal Care`) หรือรันตรง ๆ:
  `python -m scrapers.cloak_tiktok_topads --periods 30,180 --industries "Beauty & Personal Care"`
  — ลิงก์วิดีโอ / ปกในไฟล์ผลลัพธ์หมดอายุภายในไม่กี่ชั่วโมง
- TikTok Hashtag ยอดนิยม: Manual → `10` → action 8 (ใช้ login เดียวกับ Top Ads) — top 100
  hashtag ต่อประเทศ / ช่วงเวลา (7, 30, 90 วัน) / อุตสาหกรรม พร้อมจำนวนโพสต์ ยอดวิว
  กราฟความนิยมรายวัน และครีเอเตอร์ 3 อันดับแรก หรือรันตรง ๆ:
  `python -m scrapers.cloak_tiktok_hashtags --periods 30 --industries "Beauty & Personal Care"`
- TikTok วิดีโอยอดนิยม: Manual → `10` → action 9 — top 100 วิดีโอ (เฉพาะ US, JP, VN, TH, ID)
  ช่วง 7 หรือ 30 วัน เรียงตามยอดวิว / engagement / ดูเกิน 6 วิ เลือกหมวดเนื้อหาได้
  (เช่น `Beauty & Care`) — ได้ลิงก์ TikTok, ครีเอเตอร์, ผู้ติดตาม, ยอดวิว, engagement หรือรันตรง ๆ:
  `python -m scrapers.cloak_tiktok_videos --periods 30 --sorts all --categories "Beauty & Care"`
- TikTok ช่วงเวลา: ค่าเริ่มต้นคือ `ALL` (กด Enter ในเมนู หรือไม่ใส่ `--periods`) = ทุกช่วงที่เว็บมี
  (Top Ads: 7, 30, 180 วัน · Hashtag: 7, 30, 90 วัน · วิดีโอ: 7, 30 วัน) รวมในไฟล์เดียว
  แยกด้วยคอลัมน์ `period_days` — อยากได้ช่วงเดียวให้พิมพ์ตัวเลข เช่น `30`
- TikTok ทั้งสองแบบ: อย่าย่อหน้าต่างเบราว์เซอร์ระหว่างรัน (หน้าเว็บโหลดเพิ่มเฉพาะตอนที่แสดงบนจอ)
- Watsons โหมด **ทุกแบรนด์**: Manual → Watsons → action 2 → เลือก `2` (หรือใส่ `"ALL"`
  ใน `WATSONS_LINK` ของไฟล์ memory) — วนทุกแบรนด์ใน `/th/b/brandlist` (~755 แบรนด์)
  เก็บความคืบหน้าทุกแบรนด์ หยุดแล้วรันต่อได้ (เลือก resume) ตั้งจำนวนแบรนด์ต่อรอบได้
  และเลือกเก็บเฉพาะรายชื่อสินค้า+URL (เร็ว, ไว้ทำ action 3 ทีหลัง) หรือ detail เต็ม
  หน่วงระหว่างแบรนด์ 10–15 วินาทีตาม robots.txt (Crawl-delay 10; ขอให้เข้าช่วง 11:00–15:45 น.)
  ผลอยู่ที่ `data/watsons/collected_data/watsons_all_brands*_<เวลา>.xlsx` + ไฟล์สรุปรายแบรนด์
- MULTY Beauty: Manual → `11` — ไม่ต้อง login และไม่เปิดเบราว์เซอร์ (เรียก JSON API ของเว็บตรง ๆ
  ด้วย `requests`) เว็บไม่มี robots.txt
  - action 2: พิมพ์ `ALL` = ทั้งร้าน (~2,700 ชิ้น ไม่ถึง 1 นาที) หรือชื่อแบรนด์ / ลิงก์แบรนด์
    (`cosrx` จะรวม `CosRx` + `CosRx_C` ที่เว็บแยกไว้ให้ด้วย; แบรนด์ที่ไม่อยู่ในหน้ารวมแบรนด์ของเว็บ
    เช่น Cathy Doll, KIKI&CO, VT จะหาให้จากชื่อสินค้าอัตโนมัติ)
  - action 6: กด Enter = ทุกหมวดย่อย หรือ `เมคอัพ`, `เมคอัพ/ปาก`, `เมคอัพ/*` — มีคอลัมน์ `rank` ตามยอดขาย
  - action 1: ค้นจากชื่อสินค้า (ชื่อส่วนใหญ่เป็นภาษาอังกฤษ เช่น `sunscreen` ได้มากกว่า `กันแดด`)
  - action 3: หมวดย่อย, คำอธิบาย, ทุกสี/ขนาดพร้อมราคาและ stock, รูป (~1.5 วินาที/ชิ้น — ถ้าเกิน 300 ชิ้น
    จะถามว่าจะเปิดกี่ชิ้น เรียงจากขายดีสุด)
  - action 4: รีวิวมีน้อยมาก — ข้ามสินค้าที่ไม่มีคะแนนโดยไม่เรียก API
  - ข้อควรรู้: `sold_count_text` คือยอด "ขายแล้ว" สะสมที่เว็บแสดง (เช่น `15.49k`) — `sold_count` แปลงเป็น
    ตัวเลขโดยประมาณ (15,490) · `stock` เป็น 0 แทบทุกชิ้น (เว็บขึ้น "สินค้าหมด" ทั้งร้าน ณ พ.ย. 2026)
  - Auto: ใส่ `"MULTYBEAUTY_LINK": ["ALL"]` (หรือชื่อแบรนด์ / ลิงก์) ในไฟล์ memory → action 2 + 3
  - หรือรันตรง ๆ: `python -m scrapers.cloak_multybeauty --all --detail 100`
    (`--brands "Canmake,cosrx"`, `--categories "เมคอัพ/ปาก"`, `--keywords sunscreen`, `--sort best_seller`)
- Lemon8: Manual → `12` — ไม่ต้อง login และไม่เปิดเบราว์เซอร์ (อ่านข้อมูลที่เว็บฝังมาในหน้า + JSON ตอน
  "โหลดเพิ่ม" ด้วย `requests`) robots.txt อนุญาตทุก bot
  - action 6: เก็บโพสต์จาก feed (กด Enter = `บิวตี้`; ใส่ `fashion`, `แฟชั่น`, ลิงก์ feed หรือ `ALL` ได้)
    feed เป็นแบบ "แนะนำ" ที่สุ่มใหม่ทุกครั้งและไม่มีจุดจบ จึงต้องกำหนดจำนวนโพสต์ต่อ feed (ค่าเริ่มต้น 500
    ≈ 2 นาที) — ได้ชื่อโพสต์, ข้อความย่อ, ไลก์, ผู้โพสต์, วันที่โดยประมาณ (อ่านจากเลข id โพสต์)
  - action 3: รายละเอียดทีละโพสต์ (~2 วินาที/โพสต์; ถ้าเกิน 300 จะถามว่าจะเปิดกี่โพสต์ เรียงจากไลก์มากสุด) —
    เนื้อหาเต็ม, hashtag, วันโพสต์, ยอดวิว, ไลก์, เซฟ, จำนวนคอมเมนต์, engagement rate,
    `image_text_ocr` (ข้อความที่เว็บอ่านจากรูป — มักมีชื่อแบรนด์/สินค้าบนแพ็กเกจ), สรุป AI ของเว็บ,
    ผู้ติดตามของคนโพสต์ — ใช้ไฟล์จาก action 6 หรือวางลิงก์ / เลข id โพสต์เองก็ได้
  - action 4: คอมเมนต์ + คำตอบกลับ (ข้อความ, ไลก์, เวลา, คนคอมเมนต์, `is_post_author` = เจ้าของโพสต์ตอบเอง)
    คำตอบเรียงต่อท้ายคอมเมนต์ของมัน — เว็บให้ทีละ 2 คอมเมนต์ (~1.5 วินาที/ครั้ง) จึงจำกัดจำนวนแถวต่อโพสต์
    (ค่าเริ่มต้น 100 รวมคำตอบ, `0` = ทั้งหมด) · ถ้ามาจาก action 3 จะข้ามโพสต์ที่มี 0 คอมเมนต์และเรียงโพสต์ที่
    คอมเมนต์เยอะสุดก่อน · ถ้าเกิน 50 โพสต์จะถามว่าจะเก็บกี่โพสต์ · ลำดับคอมเมนต์เป็นแบบ "ยอดนิยม" ของเว็บ
    ไม่ใช่ตามเวลา
  - action 1: กระแสแบรนด์ / คีย์เวิร์ด — พิมพ์ชื่อคั่นด้วย `,` (ใช้ `|` รวมชื่ออื่นของแบรนด์เดียวกัน เช่น
    `mistine|มิสทีน , srichand|ศรีจันทร์`) หรือกด Enter = อ่าน `brand_master.xlsx` (คอลัมน์ `keyword_en`,
    `keyword_th`, `aliases`) หรือใส่ path ไฟล์ .xlsx/.csv ที่มีคอลัมน์ brand / keyword / name
    - ต่อชื่อ: ลอง hashtag (`#ชื่อ` ตัวพิมพ์เล็ก ไม่มีเว้นวรรค — เว็บแยกตัวพิมพ์เล็ก/ใหญ่) → ยอดวิวสะสม, ผู้ติดตาม,
      จำนวนโพสต์ใน N วันล่าสุด (ค่าเริ่มต้น 30) และเปิดหน้าคีย์เวิร์ดของเว็บ (หน้าค้นหา หรือหน้า AI "experience"
      ที่มียอดอ่านรวม)
    - ไฟล์ `lemon8_keyword_scan_<เวลา>.xlsx` มี 2 ชีต: `summary` (1 แถวต่อแบรนด์) และ `posts` (โพสต์ที่เจอ +
      `found_via`, `mentions_brand` = โพสต์พูดถึงแบรนด์จริง — ผลค้นหาของชื่อสั้น/คำทั่วไปมักไม่ตรง)
    - ชื่อไทยกับอังกฤษคนละ hashtag และต่างกันมาก (#srichand 30 วิว vs #ศรีจันทร์ 3.8 ล้าน) — ใส่ชื่อไทยด้วยเสมอ;
      ใน brand_master มีชื่อไทยแค่ 37 จาก 155 แบรนด์ และบางชื่อสะกดต่างจากที่คนใช้ (มิสทิน vs #มิสทีน)
    - ~10 วินาที/แบรนด์ (155 แบรนด์ ≈ 30 นาที) ตั้งจำนวนแบรนด์ต่อรอบและรันต่อได้ · เลือก `1,3` เพื่อเอายอดวิว/เซฟ
      ของโพสต์ที่เจอ
  - เลือก `6,3` (หรือ `6,3,4`, `1,3,4`) จะได้ไฟล์รวมใน `data/combined_output/` (ชีต `final_products` = โพสต์ +
    รายละเอียด จับคู่ด้วย `post_id`, ชีต `reviews` = คอมเมนต์)
  - ข้อควรรู้: แท็บ `สกินแคร์` บนเว็บแทบว่าง (มี 2 โพสต์ที่ไม่เกี่ยวกับสกินแคร์ ณ พ.ย. 2026) — โพสต์สกินแคร์
    อยู่ใน `บิวตี้` อยู่แล้ว · feed บิวตี้มีเรื่องทำผม / ทำเล็บ / ทำฟันปนมาด้วย · ลิงก์รูป (`cover_url`)
    หมดอายุภายในไม่กี่วัน · สคริปต์เก่า `scripts/lemon8_scraper.py` อ่านคอมเมนต์ด้วยชื่อฟิลด์เดิมที่เว็บเลิกใช้แล้ว
  - หรือรันตรง ๆ: `python -m scrapers.cloak_lemon8 --feeds beauty --max 500 --detail 100 --comments 20`
    (`--posts "<ลิงก์หรือ id>,…"` = รายละเอียด (+ คอมเมนต์ถ้าใส่ `--comments -1`), `--max-comments 0` = ทุกคอมเมนต์,
    `--no-replies` = ไม่เอาคำตอบกลับ, `--resume` = ต่อจาก checkpoint)
    · สแกนแบรนด์: `python -m scrapers.cloak_lemon8 --brands-file brand_master.xlsx --days 30 --max-brands 20`
    หรือ `--keywords "mistine|มิสทีน,srichand|ศรีจันทร์"`
- PChome 24h / Namshi / Trendyol (เพิ่ม 2026-12): ไม่ต้อง login ไม่เปิดเบราว์เซอร์ (`requests` ธรรมดา
  ผ่าน `scrapers/_plain_common.py`) — **อ่าน robots.txt ของเว็บก่อนทุกครั้งแล้วทำตาม** ถ้าอ่านไม่ได้จะไม่ดึงอะไร
  ใช้ User-Agent แบบเปิดเผยตัว (`Mozilla/5.0 (compatible; ProductResearchBot/1.0)` แก้ได้ด้วย env
  `SCRAPER_USER_AGENT`) · เจอ 403/429/หน้า challenge จะรอแล้วลองใหม่ และหยุด (เก็บข้อมูลที่ได้แล้ว) ถ้าเจอซ้ำ —
  ไม่มีการหลบการบล็อก · ทั้งสามเว็บมีเฉพาะ Manual mode (ยังไม่ต่อ Auto/memory JSON) ·
  ยังไม่ได้อ่านเงื่อนไขการใช้งาน (ToS) ของทั้งสามเว็บ — เช็กก่อนนำข้อมูลไปใช้เชิงพาณิชย์
  (แหล่งข้อมูลภายนอกระบุว่า ToS ของ Trendyol ห้ามดึงข้อมูลอัตโนมัติโดยไม่ได้รับอนุญาต)
  - PChome 24h: Manual → `13` — ค้นผ่าน search API สาธารณะของเว็บ (20 ชิ้น/หน้า สูงสุด 100 หน้า = 2,000 ชิ้นต่อคำค้น)
    - action 1: คีย์เวิร์ด (ภาษาจีนได้ผลดีสุด เช่น `精華液`, `防曬`) เรียงตามยอดขาย / ความเกี่ยวข้อง / ราคา ·
      action 2: ชื่อแบรนด์ — เว็บไม่มีตัวกรองแบรนด์ จึงค้นเป็นคีย์เวิร์ด และมีคอลัมน์ `title_mentions_target`
      บอกว่าชื่อ/คำอธิบายสินค้ามีชื่อแบรนด์จริงไหม (ตัวกรองเอง) · คอลัมน์ `brand` ในผลค้นหาว่างเสมอ — ได้แบรนด์จาก action 3
    - action 3: ชื่อ, แบรนด์, คำอธิบาย, ราคา, คะแนน, จำนวนรีวิว, สต็อก, รูป · action 4: เฉพาะรีวิวที่หน้าสินค้าแสดง
      (**ไม่เกิน 10 ต่อสินค้า**)
    - เว็บ**ไม่แสดงยอดขาย** — ใช้ `review_count` เป็นตัวแทนคร่าว ๆ ได้อย่างเดียว · host `ecapi` ถูก robots.txt ห้าม
      จึงไม่ได้ใช้
    - รันตรง ๆ: `python -m scrapers.cloak_pchome --keywords "精華液,防曬" --max 200 --detail 20 --reviews`
      (`--brands`, `--sort best_seller|relevance|price_asc|price_desc`)
  - Namshi: Manual → `14` (UAE `uae-en` เท่านั้นที่ตั้งใจรองรับ) — **ไม่มีค้นหาด้วยคีย์เวิร์ด** (robots.txt ห้าม `?q=`)
    ใช้หมวดและแบรนด์เท่านั้น
    - action 6: รหัสหมวด เช่น `women-beauty-skincare` หรือ URL — หน้ารายการหนึ่งให้ได้สูงสุด 500 ชิ้น (60/หน้า ×
      9 หน้า) จึงเปิดหมวดย่อยต่อให้ (2 ระดับ สูงสุด 40 หน้ารายการต่อหมวด) สินค้าไหนอยู่หลายหมวดจะเก็บหมวดที่ลึกสุด ·
      action 2: หน้าแบรนด์ เช่น `skin1004`, `men-beauty/clinique`
    - ได้ราคา, คะแนน, จำนวนรีวิว และ "N+ sold recently" (`sold_recently_text` / `sold_recently_min` — เป็นตัวเลขกลม ๆ
      ของช่วงหลัง ไม่ใช่ยอดขายสะสม; `_min` = ค่าต่ำสุดของ "N+") · action 3: แบรนด์, SKU, คำอธิบาย, สรุปคะแนน · ไม่มี action รีวิว
    - **ยังไม่เคยทดสอบกับเว็บจริงด้วย `requests`** — จากเครื่องที่พัฒนา Namshi รับ connection แต่ไม่ตอบ HTTP
      (robots.txt ก็ timeout ทั้ง Python และ curl) ทั้งที่เบราว์เซอร์เปิดได้ ตัวพาร์สทดสอบกับหน้าที่สร้างใหม่จากโครงสร้างจริง
      ที่เห็นในเบราว์เซอร์ — ลองรันบนเครื่องคุณหนึ่งรอบ ถ้า timeout เหมือนกัน scraper จะหยุดเองโดยไม่ดึงอะไร
    - รันตรง ๆ: `python -m scrapers.cloak_namshi --categories women-beauty-skincare --max 200 --detail 20`
      (`--brands skin1004`, `--no-expand`, `--subcategories <code>` = แค่ดูรายชื่อหมวดย่อย)
  - Trendyol: Manual → `15` — **ไม่มีค้นหาด้วยคีย์เวิร์ด** (robots.txt ห้าม `/sr` และ `?q=`) ใช้หน้าหมวดและหน้าแบรนด์ในหมวด
    - เว็บเด้งไปหน้าเลือกประเทศ (`/en/select-country`) เมื่อเข้าจากไทย — scraper ส่งคุกกี้ที่หน้านั้นตั้งให้เองตอนเลือก
      Türkiye (`storefrontId=1; countryCode=TR; language=tr`) ถ้าเว็บยังส่งไปหน้าเลือกประเทศ จะหยุดทันที
    - action 6: preset `kozmetik` (ความงามทั้งหมด ~378,000 ชิ้น) / `cilt-bakimi` (สกินแคร์) หรือ slug/URL เช่น
      `cilt-bakimi-x-c85` — 36 ชิ้น/หน้า ลำดับตามค่าเริ่มต้นของเว็บ (คอลัมน์ `rank`) **ควรตั้งจำนวนสูงสุด** ·
      action 2: หน้าแบรนด์ในหมวด `…-x-b<id>-c<id>` (เปิดแบรนด์ในหน้าหมวดบนเว็บแล้วคัดลอกลิงก์มา)
    - ยอดขายเป็นตัวเลข**ปัดหยาบ** มีหน่วยแบบตุรกี: `3000+`, `5B+` (B = bin = พัน), `105,1B`, `1M` — ไฟล์เก็บทั้งข้อความ
      (`order_count_text`) และตัวเลขที่แปลงแล้ว (`order_count`, ค่าต่ำสุดเมื่อมี `+`) · หน้ารายการมี `order_count`
      (จำนวนสั่งซื้อที่เว็บแสดงบนการ์ดสินค้า — ข้อมูลไม่ได้ระบุช่วงเวลาที่นับ) กับ `favorite_count` · หน้าสินค้า (action 3) เพิ่ม `order_count_3d` (3 วันล่าสุด),
      `basket_count`, `page_view_count`, ผู้ขาย, บาร์โค้ด, หมวดเต็ม, คุณสมบัติสินค้า
    - action 4: รีวิว 20 รายการแรกที่ฝังในหน้าสินค้า (ภาษาตุรกี) — **ไม่เกิน 20 ต่อสินค้า**
    - รันตรง ๆ: `python -m scrapers.cloak_trendyol --categories cilt-bakimi --max 360 --detail 20 --reviews`
  - เลือก `1,3,4` (PChome), `6,3` (Namshi) หรือ `6,3,4` (Trendyol) จะได้ไฟล์รวมใน `data/combined_output/`
- Noon (เพิ่ม 2026-12): ใช้โครง `requests` + robots.txt แบบเดียวกับสามเว็บข้างบน · Manual → `16` (ตั้งใจรองรับ
  `uae-en`) · **ไม่มีค้นหาด้วยคีย์เวิร์ด** (robots.txt ห้ามหน้า search) · ยังไม่ได้อ่านเงื่อนไขการใช้งานฉบับเต็ม
  - **ยังรันกับเว็บจริงด้วย `requests` ไม่ได้** — ณ 2026-12-11 จากเครื่องที่พัฒนา noon.com ไม่ตอบสคริปต์เลย
    (robots.txt ก็ timeout) ทั้งที่เบราว์เซอร์ปกติเปิดได้ scraper จะหยุดเองโดยไม่ดึงอะไร และไม่มีการหลบการบล็อก ·
    ตัวอ่านข้อมูลทดสอบกับชิ้นส่วนจากหน้าจริง (ตัดข้อความยาวให้สั้น) เท่านั้น
  - action 6: preset `beauty` / `skincare` / `makeup` / `haircare` / `fragrance` / `personal-care`, path หมวด หรือ URL ·
    action 2: รหัสแบรนด์ เช่น `cerave`, `skin1004`, `la_roche_posay` (เฉพาะแผนก: `beauty/skin-care-16813/cerave`)
  - 50 ชิ้น/หน้า สูงสุด 2,500 ต่อหน้ารายการ — หมวดที่ใหญ่กว่านั้นจะอ่านหมวดย่อยต่อให้ จำนวนสูงสุดที่ตั้งนับรวมทั้งเป้าหมาย
  - ได้ราคา, ส่วนลด, คะแนน, จำนวนรีวิว, อันดับขายดีในหมวด (`best_seller_rank` เช่น `#1 in Face Moisturizers`),
    ผู้ขาย + คะแนนผู้ขาย · action 3 เพิ่มสเปก, คำอธิบาย, ผู้ขายรายอื่น, รูป · action 4 ได้**ไม่เกิน 5 รีวิวต่อสินค้า**
    (ไม่เก็บชื่อผู้รีวิว)
  - เว็บ**ไม่แสดงยอดขาย** — มีแค่อันดับขายดีกับลำดับ popularity (`rank`) · `stock_shown` เว็บแสดงสูงสุด 10
  - รันตรง ๆ: `python -m scrapers.cloak_noon --categories skincare --max 500 --detail 20 --reviews 20`
    (`--brands cerave,skin1004`, `--no-expand`, `--subcategories skincare`)
- `scrap_agent.py` ใช้ไฟล์ memory JSON ที่ `MEMORY_FILE` (แก้ path ได้ในไฟล์
  หรือพิมพ์ path ใหม่ตอนรัน)
