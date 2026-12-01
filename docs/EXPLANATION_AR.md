# شرح كامل لكل حاجة في الـ Pipeline (Extract + Validate + Transform + Quality)

الملف ده بيشرح **كل ملف وكل function وكل قرار** اتعمل في الـ zip، وليه اتعمل كده. اتكتب عشان مصطفى يقدر يشرحه للفريق، وكل عضو يفهم شغله وعلاقته بالباقي.

> **مهم:** الأرقام في الملف ده اتطلعت من تشغيل فعلي على ملفات Olist الحقيقية (9 ملفات). الـ Airflow DAG **مش** جوه الـ zip (ده شغلك إنت)، ومفيش حاجة منه اتجربت.

---

## 0) الصورة الكبيرة

```
data/raw (9 ملفات CSV)
   │  Extract   (سارة)      src/extract/
   ▼
data/staging/*.parquet  + manifest.json
   │  Validate  (مريم)      src/transform/validate.py
   ▼  (يقرر: يكمل ولا يقف)
   │  Transform (مريم)      src/transform/clean.py + build.py
   ▼
data/clean/*.parquet        (الجداول النضيفة، 9 جداول + payments_by_order)
data/star/*.parquet         (الـ 5 جداول بتاعة الـ Star Schema)
data/rejected/*.csv         (الصفوف المرفوضة وسبب الرفض)
   │  Load      (جنة)       ← مش موجود في الـ zip، ده شغلها
   ▼
PostgreSQL  (Star Schema)
   │  Quality   (مريم)      src/quality/
   ▼
data/quality/quality_report.json + .csv
```

**القاعدة الأساسية:** كل مرحلة بتكتب ناتجها في فولدر، والمرحلة اللي بعدها بتقراه من هناك. الـ DAG بيمرر **المسارات** بس، مش الـ DataFrames (الداتا الكبيرة مينفعش تتمرر بين الـ tasks في Airflow).

### إزاي تشغله (من غير Airflow)

```bash
pip install -r requirements.txt

# المشروع كله على الداتا الكاملة (حوالي 9 ثواني على الجهاز اللي جربت عليه)
python -m src.run_local --raw data/raw --workdir data/run_full

# على الـ Sample الصغير (أقل من ثانية)
python -m src.run_local --raw data/sample --workdir data/run_sample

# ومعاهم ملفات CSV نضيفة بـ utf-8-sig زي ما الـ Roadmap طلبت
python -m src.run_local --raw data/raw --workdir data/run_full --export-csv

# الاختبارات والـ style والـ coverage
python -m pytest -q --cov=src tests
python -m flake8 --max-line-length=100 src tests
```

---

## 1) شجرة الملفات (كل ملف بيعمل إيه)

| الملف | وظيفته |
|---|---|
| `requirements.txt` | المكتبات: pandas وpyarrow وrequests وpytest وflake8 |
| `.env.example` | أسماء متغيرات البيئة (المسارات). نسخها لـ `.env` ومتحطش أسرار في الكود |
| `.gitignore` | يمنع رفع الداتا الكبيرة والـ `.env` على GitHub |
| `README.md` | تشغيل سريع |
| `src/run_local.py` | يشغل الـ 4 مراحل ورا بعض من غير Airflow (للتجربة) |
| **`src/extract/`** | **سارة** |
| `extract/config.py` | الـ Registry: اسم كل ملف وأعمدته المتوقعة وأعمدته الرقمية + المسارات |
| `extract/csv_extractor.py` | قراية الـ CSV بأمان وحفظها في staging |
| `extract/api_extractor.py` | الـ REST API بـ retry وcache وfallback |
| `extract/sample.py` | عمل Sample صغير ومترابط |
| `extract/errors.py` | `ExtractError` |
| `extract/__init__.py` | `run_extract()`: نقطة الدخول للـ DAG |
| `extract/__main__.py` | تشغيل من التيرمنال: `python -m src.extract` |
| **`src/transform/`** | **مريم** |
| `transform/config.py` | المسارات والثوابت (حدود البرازيل، الترجمات الناقصة، إلخ) |
| `transform/helpers.py` | دوال تنضيف صغيرة بتتكرر (المدن، الـ zip، التواريخ، الرفض) |
| `transform/validate.py` | فحص الداتا الخام (`validate_raw`) |
| `transform/clean.py` | 9 دوال تنضيف، واحدة لكل Milestone |
| `transform/build.py` | بناء الـ 5 جداول |
| `transform/pipeline.py` | `run_validate()` و`run_transform()`: نقط الدخول للـ DAG |
| **`src/quality/`** | **مريم** |
| `quality/checks.py` | الفحوصات نفسها وحفظ التقرير |
| `quality/__init__.py` | `run_quality()`: نقطة الدخول للـ DAG |
| `tests/` | 27 اختبار (بداية لحبيبة) |
| `data/sample/` | Sample من 1000 أوردر (من التسليمات المطلوبة) |

---

## 2) مرحلة Extract (سارة)

**الشغل الوحيد:** تقرا الملفات بأمان وتحفظها. **مفيش تنضيف هنا خالص.**

### 2.1 `config.py`: الـ Registry
لكل ملف من الـ 9 مكتوب: اسمه، وأعمدته المتوقعة، وأعمدته الرقمية.

- **ليه؟** مكان واحد لو الداتا اتغيرت. وبيحل Risk رقم 3 (تغيّر الـ Schema) لأن الكود بيقارن اللي جاي باللي متوقع.
- **ليه الباقي كله نص؟** الـ IDs والـ zip codes لازم تفضل نص عشان الصفر في الأول ميضيعش (`"01037"` مش `1037`). والتواريخ بتفضل نص لأن تحويلها شغل مريم.
- أسماء الأعمدة اللي فيها الـ typo (`product_name_lenght`) سايبها زي ما هي في الـ Registry لأنها اللي في الملف الخام. مريم هي اللي بتصلحها.
- المسارات بتيجي من متغيرات بيئة (`RAW_DIR` و`STAGING_DIR`...) عشان Docker وAirflow يغيروها من غير ما نلمس الكود. ده متطلب الأمان في الوثيقة (مفيش حاجة مكتوبة بإيد).

### 2.2 `csv_extractor.py`
**`extract_csv(name, raw_dir)`**: بتقرا ملف واحد وترجع DataFrame. الخطوات:

1. تتأكد إن الاسم موجود في الـ Registry.
2. تتأكد إن الملف موجود وحجمه مش صفر.
3. تقرا الـ header بس (`nrows=0`) وتقارن الأعمدة بالمتوقع. لو فيه عمود ناقص ترمي `ExtractError`.
4. تقرا الملف كله بالأنواع المحددة.
5. لو الـ encoding غلط تجرب `utf-8` ثم `utf-8-sig` ثم `latin-1`.
6. لو الملف فيه header من غير صفوف ترمي خطأ.

**ليه "Fail fast"؟** لما الـ task تفشل بسرعة وبرسالة واضحة، Airflow يعيد المحاولة ويسجل السبب. أحسن بكتير من إن الداتا الغلط تعدي وتبوّظ المراحل اللي بعدها.

**`extract_all_csv()`**: بتعمل ده للـ 9 ملفات، وتحفظ كل واحد `data/staging/<name>.parquet`، وتكتب `manifest.json` فيه المسار وعدد الصفوف.

**ليه Parquet مش CSV؟**
- بيحفظ **نوع كل عمود** (CSV بيضيع الأنواع، والـ zip ممكن يرجع رقم).
- أسرع وأصغر (الـ staging كله حوالي 54MB).
- محتاج `pyarrow` (موجودة في `requirements.txt`).

### 2.3 `api_extractor.py`
**`fetch_json(url, ...)`** دالة عامة بتعمل:

1. تجرب حتى 3 مرات، وتستنى 2 ثم 4 ثم 8 ثواني (Exponential backoff).
2. تعيد المحاولة لو الخطأ Timeout أو 429 أو 500/502/503/504 (أخطاء مؤقتة)، لكن مش لو 404 مثلاً.
3. لو نجحت تحفظ نسخة في `data/cache/`.
4. لو فشلت كلها تستخدم الـ Cache، وبعده الملف الاحتياطي `data/fallback/`.
5. لو مفيش حاجة ترمي `ExtractError`.

ده هو بالظبط مخفف Risk رقم 1 في الوثيقة (Cache + Retry with backoff + Fallback dataset).

**`extract_fx_rate()`**: مثال لـ API سعر صرف (BRL مقابل USD).

> **تحذير:** الـ API ده **ماتجربش** (البيئة اللي اشتغلت فيها مفيهاش إنترنت). الرابط الافتراضي مش متأكد منه. سارة لازم تجربه وتعدل `FX_API_URL` وسطور قراية الرد لو اختارتوا API تاني. واختيار الـ API لسه قرار فريق مفتوح.

### 2.4 `sample.py`
**`make_sample(raw_dir, out_dir, n_orders=1000, seed=42)`**:

1. بتاخد 1000 أوردر عشوائي (الـ seed ثابت فالنتيجة نفسها كل مرة).
2. بتجيب **بس الصفوف المرتبطة بيهم**: الأصناف، العملاء، المنتجات، البائعين، المدفوعات، التقييمات، والـ geolocation لـ zips دي بس.

**ليه مش `head(1000)` من كل ملف؟** لأنه هيقطع العلاقات (أصناف من غير أوردراتها). اتأكدت إن كل العلاقات في الـ Sample سليمة. الناتج: 1000 أوردر و1121 صنف و999 عميل.

### 2.5 `run_extract()`
نقطة الدخول للـ DAG. بترجع الـ manifest. وفيها `with_api=True` لو الفريق قرر يستخدم الـ API.

---

## 3) مرحلة Validate (مريم): فحص الداتا الخام

**الهدف:** تقرر قبل أي تنضيف: الداتا دي سليمة بما يكفي نكمل عليها؟ (متطلب FR-03).

**`validate_raw(df, name)`** بتعمل 5 أنواع فحص، وكل فحص نتيجته من 3:

| النتيجة | معناها | إيه اللي بيحصل |
|---|---|---|
| `pass` | مفيش مشكلة | يكمل |
| `warn` | قيم قليلة غلط (أقل من 2%) | يكمل، وصفحة التنضيف هتعالجها |
| `fail` | الشكل نفسه غلط أو الغلط كتير (أكتر من 2%) | الـ task تفشل |

**الفحوصات:**
1. **الأعمدة:** كل الأعمدة المتوقعة موجودة؟ (fail لو ناقص).
2. **الأنواع:** الأعمدة الرقمية فعلاً رقمية؟ (fail).
3. **الـ Keys:** مفيش null في أعمدة المفاتيح؟ (fail).
4. **المدى:** مثلاً `price >= 0`، و`review_score` بين 1 و5، وإحداثيات جوه البرازيل.
5. **التواريخ:** القيم الموجودة بتتحول لتاريخ؟

وبيسجل كمان **عدد الصفوف المكررة** كمعلومة بس (بتتشال في التنضيف).

**ليه 2%؟** عشان يطابق الـ KPI في الوثيقة (نسبة جودة الداتا 98% أو أكتر).

**`run_validate()`** بتعمل ده للـ 9 جداول، وتحفظ `validation_report.json`، وبعدين لو أي جدول فشل ترمي `ValidationError` فيها أسماء كل الجداول الفاشلة (مش بتقف عند أول واحد).

**اللي طلع في التشغيل الحقيقي:** مفيش جدول فشل. 3 تحذيرات بس: إحداثيات برا البرازيل في الـ geolocation (31 للـ lat و37 للـ lng)، و4 منتجات وزنها صفر.

---

## 4) مرحلة Transform: التنضيف (`clean.py` و`helpers.py`)

**قواعد كل دالة تنضيف:**
- بتاخد الجدول الخام وترجع **جدول جديد** (الأصلي مبيتعدلش).
- الصفوف اللي بتتشال لسبب غلط بتتسجل في `rejects` مع السبب.
- مبتقراش ولا بتكتب ملفات (ده شغل الـ pipeline).

### 4.1 الدوال المساعدة (`helpers.py`)

**`normalize_city_value`**: بتخلي اسم المدينة قابل للمقارنة:

1. تشيل التشكيل (`são paulo` ← `sao paulo`).
2. تحول علامات الاقتباس الغريبة (`´`) لـ `'`.
3. حروف صغيرة.
4. تاخد الجزء اللي قبل `/` أو `\` أو `,` أو ` - ` أو `(`.
5. تشيل `-uf` من الآخر (`andira-pr` ← `andira`).
6. تشيل المسافات الزيادة.
7. لو مفيش حروف (مثل `04482255`) ترجع `unknown`.
8. تطبق تصحيحات يدوية (`sbc` ← `sao bernardo do campo`، و`sp` ← `sao paulo`).

**نقطة مهمة:** الشرطة والـ apostrophe **جوه** الاسم بتفضل (`mogi-guacu`، و`dias d'avila`) لأنها أسماء حقيقية. فيه 451 عميل مدينتهم فيها شرطة وهي سليمة.

**`map_unique`**: بتطبق الدالة مرة واحدة على كل قيمة مختلفة بدل كل صف. ده اللي بيخلي تنضيف مليون صف جيوغرافي بياخد أجزاء من الثانية.

**`fix_zip`**: تسيب الأرقام بس وتكمل لـ 5 خانات بأصفار (`1037` ← `01037`). في داتاك كلها أصلاً 5 خانات، بس الدالة بتحمي لو جت داتا تانية.

**`to_datetime`**: بتحول لتاريخ، وأي قيمة مش مفهومة تبقى `NaT` مع تحذير بعددها. **مبنخترعش تواريخ أبداً.**

**`record_rejects`**: بتسجل الصفوف المرفوضة مع `reject_reason` (Risk رقم 2: log rejected records).

### 4.2 الدوال التسعة (حسب الـ Roadmap)

**1. `clean_customers`** (99,441 صف)
- تشيل المسافات من الـ IDs.
- المدينة: `normalize_city`. الولاية: حروف كبيرة. الـ zip: 5 خانات.
- تشيل التكرار على `customer_id` (طلع 0).

**2. `clean_sellers`** (3,095 صف)
- نفس الفكرة. المدن في الـ sellers هي الأوسخ: 36 مدينة اتغيرت، منها `lages - sc` ← `lages`، و`sao paulo / sao paulo` ← `sao paulo`، و`04482255` ← `unknown`.

**3. `clean_geolocation`** (1,000,163 صف ← 19,010 صف)
1. تشيل التكرار الكامل (**261,831 صف**، يعني 26%).
2. تنضف المدينة والولاية والـ zip.
3. ترفض الإحداثيات برا البرازيل (**33 صف** بعد شيل التكرار، متسجلين في `data/rejected/geolocation_rejected.csv`).
4. تجمّع بالـ zip: **median** للإحداثيات، و**أكتر مدينة وولاية تكراراً**.

**ليه التجميع؟** الـ zip الواحد كان ليه عدة إحداثيات، ولو ربطته بالعملاء مباشرة الصفوف هتتضاعف (row explosion). بعد التجميع: صف واحد لكل zip.

**ليه median مش average؟** عشان نقطة شاذة وحدة متحركش النتيجة. وفي التعادل في المدينة بنختار أبجدياً عشان النتيجة تكون ثابتة كل مرة.

**4. `clean_category_translation`**
- تشيل المسافات وتشيل التكرار.
- **تضيف التصنيفين الناقصين:** `pc_gamer` ← `pc_gamer`، و`portateis_cozinha_e_preparadores_de_alimentos` ← `portable_kitchen_and_food_preparers`.
- تضيف صف `unknown` ← `unknown` (للمنتجات اللي من غير تصنيف).
- لو ظهر تصنيف ناقص جديد في داتا تانية، بيتحط باسمه نفسه مع تحذير بدل ما يتحول لـ null.

**5. `clean_products`** (32,951 صف)
- تصلح الـ typo: `product_name_lenght` ← `product_name_length`، و`product_description_lenght` ← `product_description_length`.
- **610 منتج من غير تصنيف** ← `unknown`.
- الأوزان والأبعاد اللي قيمتها صفر أو أقل بتتعامل كأنها ناقصة (4 منتجات وزنها 0 جرام).
- **الأطوال وعدد الصور** الناقصة (610) بتتملا بالـ **median** العام.
- **الوزن والأبعاد** الناقصة بتتملا بـ **median التصنيف**، ولو التصنيف كله ناقص بـ median عام.
- تضيف `product_category_name_english` من جدول الترجمة.

> **قرار ممكن تغيره:** الـ Roadmap سمحت بـ median أو صفر لعدد الصور والأطوال. اخترت median. لو عايزين نكون أكتر أمانة (الـ 610 دول غالباً إعلانات من غير بيانات) ممكن نملاها صفر.

**6. `clean_orders`** (99,441 صف)
- 5 أعمدة تواريخ ← datetime.
- التواريخ الناقصة تفضل `NaT` (160 مفيهمش approval، و1,783 مفيهمش carrier، و2,965 مفيهمش تسليم).
- الـ status حروف صغيرة.
- **عمود جديد `has_timestamp_anomaly`:** بيعلّم الأوردر اللي ترتيب تواريخه غلط (الموافقة قبل الشراء، أو الشحن قبل الموافقة، أو التسليم قبل الشحن)، أو status = `delivered` ومفيش تاريخ تسليم. **طلع 1,390 أوردر.** معظمهم (1,359) تاريخ شحن قبل الموافقة. بنعلّمهم بس، مبنغيرش تواريخهم.

**7. `clean_order_items`** (112,650 صف)
- `shipping_limit_date` ← datetime.
- بترفض: السعر أو الشحن سالب (طلع 0)، وأي صف order_id أو product_id أو seller_id بتاعه مش موجود في الجدول الأساسي (طلع 0).
- بتسجل بس (من غير ما تشيل): 383 صف شحنه صفر (طبيعي، شحن مجاني)، و4,074 سعر عالي جداً حسب قاعدة IQR (الأسعار موزعة بشكل منحرف، فده طبيعي).

**8. `clean_payments`** (103,886 صف)
- `payment_type` حروف صغيرة.
- الـ 3 صفوف `not_defined` ← `unknown` (اتأكدت إنهم كلهم قيمتهم صفر وأوردراتهم canceled).
- بتسجل المدفوعات اللي قيمتها صفر حسب حالة الأوردر: `delivered: 4`، و`canceled: 3`، و`shipped: 2`.

**`aggregate_payments`**: بتجمع المدفوعات لكل أوردر (لأن الأوردر ممكن يتدفع على أكتر من مرة): `total_payment_value` و`payment_count` و`max_installments` و`main_payment_type`. **بنستخدمها للمطابقة في Quality، مش في الـ Fact.**

**9. `clean_reviews`** (99,224 صف)
- تواريخ ← datetime.
- التعليقات: تشيل `\r\n` وتوحد المسافات (3,852 تعليق كان فيه سطور جديدة).
- التعليق الفاضي ← `"No comment"`، **ومعاه أعمدة `has_comment_title` و`has_comment_message`** (عملت الاتنين، الـ Roadmap كانت بتقول واحد منهم).
- تشيل التكرار على `(review_id, order_id)` وتفضل الأحدث.

**`latest_review_per_order`**: لو احتجتوا تقييم واحد لكل أوردر. **ملحوظة مهمة:** فيه 551 أوردر ليه أكتر من تقييم، و814 `review_id` مكرر لكن لأوردرات مختلفة (تقييم واحد لأكتر من أوردر). عشان كده مشيلناش التكرار على `review_id` لوحده.

---

## 5) بناء الـ 5 جداول (`build.py`)

**الـ Grain:** صف واحد لكل **صنف في أوردر** (`order_id` + `order_item_id`).

**قاعدة المفاتيح:** مفاتيح Surrogate (`customer_key` و`product_key` و`seller_key` و`sales_key`) **مش بتتعمل هنا.** PostgreSQL هو اللي بيولدها (serial/identity)، وجنة في الـ Load بتبدل الـ Natural Keys (`customer_unique_id` و`product_id` و`seller_id`) بيها. أما `date_key` (بصيغة YYYYMMDD) فهو natural key فبيتعمل هنا.

### `build_dim_customer` (96,096 صف)
- **صف لكل عميل حقيقي** (`customer_unique_id`) مش لكل `customer_id`. عندنا 99,441 `customer_id` لكن 96,096 عميل حقيقي، و2,997 منهم اشتروا أكتر من مرة بـ IDs مختلفة. لو عدّينا `customer_id` هنضخم عدد العملاء.
- لو العميل ليه أكتر من عنوان، بنختار عنوان **آخر أوردر**.
- الإحداثيات من الـ geolocation بالـ zip (269 عميل zip بتاعهم مش موجود، فإحداثياتهم `NULL`).

### `build_dim_seller` (3,095 صف)
نفس الفكرة (7 بائعين من غير إحداثيات).

### `build_dim_product` (32,951 صف)
الأعمدة العشرة بترتيب العقد.

### `build_dim_date` (774 صف)
كل يوم من أول شراء (2016-09-04) لآخر شراء (2018-10-17) **من غير ثغرات**. فيها: اليوم والشهر واسم الشهر والربع والسنة واسم اليوم و`is_weekend`.

### `build_fact_sales` (112,650 صف)
- بتربط الأصناف بالأوردرات والعملاء.
- `date_key` من تاريخ الشراء.
- `total_item_value = price + freight_value`.
- `delivery_days` = أيام من الشراء للتسليم، **للأوردرات delivered اللي ليها تاريخ تسليم بس**، والباقي `NULL` (2,461 صف).
- **`payment_value` مش في الـ Fact بقرار مقصود:** الدفع على مستوى الأوردر مش الصنف، فحطه في كل صف هيكرر القيمة ويبوّظ المجاميع.

> **حاجة المشرف ممكن يسأل عنها:** فيه **775 أوردر** مالهوش أي صنف (أغلبهم canceled أو unavailable)، فمش بيظهروا في الـ Fact لأن الـ Grain هو الصنف. ده سلوك صح مش خطأ.

---

## 6) مرحلة Quality (`quality/checks.py`)

بتشتغل على الـ 5 جداول وبتسجل لكل فحص: عدد السجلات المفحوصة، وعدد الفاشل، ونسبة النجاح. **25 فحص:**

| الفحص | الجداول | الهدف |
|---|---|---|
| الـ Primary Key مفيش فيه تكرار | الخمسة | KPI: 0% duplicates |
| مفيش null في أعمدة المفاتيح | الخمسة | KPI: 0% nulls في الـ keys |
| كل Foreign Key ليه صف مقابل في الـ Dimension | fact (4 فحوصات) | US-01 |
| `price >= 0` و`freight_value >= 0` | fact | قيم منطقية |
| `total_item_value = price + freight_value` | fact | سلامة الحساب |
| `delivery_days >= 0` | fact | قيم منطقية |
| عدد صفوف الـ Fact = عدد الأصناف النضيفة | fact | مفيش صفوف ضاعت |
| إجمالي الأوردر = المدفوع | fact مقابل payments | مطابقة الإيراد (يقبل 98% أو أكتر) |

**النتيجة في التشغيل الحقيقي:** 25 من 25 نجحوا، ونسبة نجاح السجلات **99.986%**. فحص المدفوعات: 99.69% من الأوردرات إجماليها بيطابق المدفوع لحد قرش.

**الـ Report:** بيتحفظ `quality_report.json` و`quality_report.csv` (فيهم وقت التشغيل). جنة تقدر تحمل الـ CSV في جدول Quality في الـ Database (FR-10).

**`raise_if_failed`**: لو أي فحص critical فشل ترمي `QualityError` فالـ task تفشل (متطلب US-06).

---

## 7) الـ Data Contract: شكل الجداول الخارجة من Transform

ده الاتفاق بين مريم وجنة. أسماء الأعمدة والأنواع هنا **هي اللي لازم تتطابق** مع `star_schema.dbml` بعد استبدال الـ Natural Keys بالـ Surrogate Keys.

| الجدول | الأعمدة (الاسم: النوع) |
|---|---|
| `fact_sales` | order_id: text · order_item_id: int · customer_unique_id: text · product_id: text · seller_id: text · date_key: int · order_status: text · price: float · freight_value: float · total_item_value: float · delivery_days: int (nullable) |
| `dim_customer` | customer_unique_id: text · customer_city: text · customer_state: text · customer_zip_code_prefix: text(5) · lat: float (nullable) · lng: float (nullable) |
| `dim_product` | product_id: text · product_category_name: text · product_category_name_english: text · product_name_length: int · product_description_length: int · product_photos_qty: int · product_weight_g: float · product_length_cm: float · product_height_cm: float · product_width_cm: float |
| `dim_seller` | seller_id: text · seller_city: text · seller_state: text · seller_zip_code_prefix: text(5) · lat: float (nullable) · lng: float (nullable) |
| `dim_date` | date_key: int · full_date: datetime · day: int · month: int · month_name: text · quarter: int · year: int · day_of_week: text · is_weekend: bool |

**اللي جنة تعمله في الـ Load:**
1. تحمل الـ Dimensions الأول (`ON CONFLICT DO NOTHING` على الـ Natural Key) فيتولد الـ Surrogate Key.
2. تحمل الـ Fact في جدول مؤقت، وتعمل `INSERT ... SELECT` بـ join على الـ Dimensions لاستبدال `customer_unique_id` بـ `customer_key` وهكذا.
3. `ON CONFLICT (order_id, order_item_id) DO NOTHING` عشان لو الـ Pipeline اتشغل مرتين مفيش تكرار (الـ Idempotency).

---

## 8) الـ Pipeline Glue (`pipeline.py`)

- **`load_staging`**: بتقرا الـ 9 ملفات Parquet.
- **`run_validate`**: موصوفة فوق.
- **`run_transform`**: بتنضف **الـ Dimensions الأول وبعدين الـ Transactions** (لأن `clean_order_items` محتاجة الجداول الأساسية للتحقق من العلاقات)، وتحفظ النضيف في `data/clean/`، وتبني الـ 5 جداول في `data/star/`، وتحفظ المرفوضات في `data/rejected/`. ولو `export_csv=True` بتكتب CSV بـ `utf-8-sig` في `data/cleaned_data/` (زي ما الـ Roadmap طلبت، والـ BOM بيخلي Excel يعرض العربي والبرتغالي صح).
- **`run_quality`**: بتقرا الـ 5 جداول وتشغل الفحوصات.

### إزاي تركبها في الـ DAG (مصطفى)

```python
from src.extract import run_extract
from src.transform import run_validate, run_transform
from src.quality import run_quality

# كل task بتنادي function واحدة، والمنطق كله جوه src/
extract   = PythonOperator(task_id="extract",   python_callable=run_extract)
validate  = PythonOperator(task_id="validate",  python_callable=run_validate)
transform = PythonOperator(task_id="transform", python_callable=run_transform)
# load_dims >> load_fact: شغل جنة
quality   = PythonOperator(task_id="quality_check", python_callable=run_quality)
```

> **تنبيه:** ده **شكل مبدئي** ماتجربش على Airflow. الـ imports الصح بتعتمد على إصدار Airflow عندك. والـ tasks دي بتشتغل بالمسارات الافتراضية من متغيرات البيئة. الـ Retries والـ Logging والـ `on_failure_callback` بتتحط في `default_args` بتاعتك.

---

## 9) الاختبارات (27 اختبار، coverage 88%، flake8 من غير أخطاء)

| الملف | بيختبر إيه |
|---|---|
| `test_extract.py` | ملف ناقص ← خطأ، وعمود ناقص ← خطأ، والصفر في الـ zip، والـ API بيستخدم الـ Fallback، والـ API بيفشل لو مفيش Fallback |
| `test_transform.py` | تنضيف المدن (9 حالات)، وتجميع الـ geolocation ورفض الإحداثيات، وإصلاح المنتجات، وتواريخ الأوردرات وعلامة الشذوذ، وتجميع المدفوعات، وتنضيف التقييمات، والـ Grain في الـ Fact، وتواريخ الـ Dim_Date من غير ثغرات، والـ Validate بيفشل، والـ Quality بينجح على داتا سليمة وبيكتشف الـ FK اليتيم والـ Key المكرر |
| `test_pipeline_integration.py` | تشغيل كل المراحل على الـ Sample، **واختبار الـ Idempotency** (تشغيلين ينتجوا نفس الجداول بالظبط)، وإن الـ Sample محتفظ بالعلاقات |

**ده بداية لحبيبة مش بديل:** هي تضيف عليها وتربط كل اختبار بمتطلب في خطة الاختبار.

---

## 10) أرقام التشغيل الحقيقي (للعرض)

| المرحلة | الزمن |
|---|---|
| Extract | 3.0 ثانية |
| Validate | 1.1 ثانية |
| Transform | 3.8 ثانية |
| Quality | 0.9 ثانية |
| **المجموع** | **حوالي 9 ثواني** |

| المدخل ← المخرج | الأرقام |
|---|---|
| Geolocation | 1,000,163 ← 738,332 بعد شيل التكرار ← 738,299 بعد رفض الإحداثيات ← **19,010 zip** |
| العملاء | 99,441 `customer_id` ← **96,096** عميل حقيقي |
| Fact | **112,650** صف (كل الأصناف) |
| المرفوض | 33 صف (إحداثيات برا البرازيل) |
| Quality | **25/25** فحص، **99.986%** من السجلات |

---

## 11) القرارات المفتوحة واللي معملتهوش

1. **الـ REST API:** مش متجرب. وأي API نختاره لازم نجرب رابطه ونعدل قراية الرد.
2. **تحويل العملة (FR-06):** **مش متنفذ.** الوثيقة بتقول "لو الفريق هينفذه". لو اتنفذ، الأدق سعر **تاريخي** لكل تاريخ أوردر (الداتا من 2016 لـ 2018) مش سعر النهارده.
3. **توحيد التوقيت لـ UTC (FR-06):** **مش متنفذ.** تواريخ Olist مفيهاش timezone (هي توقيت البرازيل المحلي).
4. **التقييمات (Reviews):** بتتنضف وبتتحفظ في `data/clean/` لكن **مش في الـ Star Schema** (القرار كان 5 جداول بدون review_score). لو الفريق قرر يضيف `review_score` للـ Fact، `latest_review_per_order` جاهزة.
5. **تعويض القيم الناقصة في المنتجات:** median للـ 610 منتج (ممكن نغيره لصفر).
6. **الـ Load والـ Airflow DAG:** مش في الـ zip.
7. **الـ Docker والـ CI/CD:** مش في الـ zip.

---

## 12) مين يعمل إيه بالـ zip ده

| العضو | يعمل إيه |
|---|---|
| **مصطفى** | يفك الـ zip في الـ Repo ويرفعه على فرع، ويركب الـ DAG |
| **سارة** | تراجع `src/extract/`، وتجرب الـ API وتحط الـ Fallback، وتعمل Pull Request |
| **مريم** | تراجع `src/transform/` و`src/quality/`، وتعدل قرارات التنضيف اللي تحب تغيرها (النقطة 5 فوق) |
| **جنة** | تبني الـ Load على الـ Data Contract (القسم 7)، وتحمل `quality_report.csv` في جدول |
| **حبيبة** | تبني على الاختبارات، وتربط كل اختبار بمتطلب، وتكمل الـ README والـ Docker |

---

## 13) مصطلحات سريعة

- **Staging:** منطقة وسيطة بين المراحل (الملفات اللي كل مرحلة بتسيبها للتانية).
- **Idempotent:** تشغيل نفس الـ Pipeline مرتين يدي نفس النتيجة من غير تكرار.
- **Grain:** الصف الواحد في جدول الـ Fact بيمثل إيه.
- **Natural Key:** مفتاح من الداتا نفسها (`product_id`). **Surrogate Key:** رقم بتولده الـ Database (`product_key`).
- **Fail fast:** الكود يقف بسرعة برسالة واضحة بدل ما يكمل بداتا غلط.
- **Row explosion:** الصفوف تتضاعف لما تربط جدولين العلاقة بينهم كتير لكتير.
- **Median:** القيمة الوسطى (مش بتتأثر بالقيم الشاذة زي الـ average).
- **NaT:** "Not a Time"، يعني تاريخ ناقص.
- **Parquet:** صيغة ملفات بتحفظ أنواع الأعمدة وأسرع وأصغر من CSV.
