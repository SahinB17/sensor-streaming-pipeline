# Sensor hadisələrinin axın emalı

**Tələbə** [tam ad] · **ID** M2026200725

Python simulyatoru altı temperatur sensorunun oxunuşlarını yaradır, JSONL faylına yazır və Apache Kafka-ya göndərir. Consumer hadisələri yoxlayır, sensor üzrə zaman pəncərələrinə ayırır və PostgreSQL-də saxlayır.

```mermaid
flowchart LR
    A[Sensor simulyatoru] --> B[JSONL replay faylı]
    B --> C[Kafka]
    C --> D[Python consumer]
    D --> E[PostgreSQL]
    B --> F[Pandas yoxlaması]
    E --> F
```

## İşə salmaq

Docker və Docker Compose tələb olunur. `.env.example` faylını `.env` adı ilə kopyala. `POSTGRES_USER`, öz lokal `POSTGRES_PASSWORD` dəyərini və `STUDENT_ID` sahəsini yaz. ID-ni `M` prefiksi ilə birlikdə daxil edə bilərsən. `.env` Git tərəfindən izlənmir. ID sahəsi boş olanda demo `STUDENT_MOD` dəyərindən istifadə edir.

```sh
docker compose up
```

Producer standart olaraq 2 400 mesaj göndərib dayanır. Kafka, PostgreSQL və consumer işləməyə davam edir. Kafka topic-i üç partition ilə bir dəfə yaradılır. PostgreSQL və Kafka öz named volume-larında saxlanılır. Sağlamlıq yoxlamaları bu üç daimi xidmətə tətbiq edilir. Topic yaradan və replay edən xidmətlər işlərini bitirəndə uğur kodu ilə çıxırlar.

Producer bitəndən və consumer axını emal edəndən sonra ikinci terminalda yoxla:

```sh
docker compose run --rm --no-deps producer python -m pipeline.verify
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Verifier verilən replay fayllarını göndərilmə ardıcıllığı ilə oxuyur və Pandas ilə gözlənilən pəncərə saylarını və cəmlərini müstəqil hesablayır. O, PostgreSQL-dəki ortalamaları, gecikmiş hadisə ID-lərini və qüsurlu mesajların sayını da yoxlayır. Təmiz DB üçün bir dəfə göndərilən faylı bir dəfə göstər. Həmin faylı iki dəfə göndərmisənsə, onu komandada iki dəfə göstər. Uyğunsuzluq olduqda skript sıfırdan fərqli çıxış kodu verir.

## Hadisələr və replay

| Sahə | Təyinat |
|---|---|
| `event_id` | Konfiqurasiya və sıra nömrəsindən deterministik yaradılan unikal ID |
| `event_ts` | Oxunuşun hadisə vaxtı, Unix saniyəsi (UTC) |
| `entity_id` | Sensor ID-si və Kafka mesaj açarı |
| `value` | Selsi ilə temperatur |

Consumer UTF-8 formatında JSON obyekti gözləyir. ID-lər 1–100 simvoldan ibarət olmalıdır və ASCII hərfləri, rəqəmləri, `_`, `.`, `:` və `-` qəbul edir. Kafka açarı `entity_id` ilə uyğun olmalıdır. Vaxt 0–4 102 444 800 aralığında tam saniyə olmalıdır. Dəyər sonlu JSON ədədi, ±1 000 000 aralığında və ən çox altı onluq mərtəbəli olmalıdır.

`data/replay.jsonl` üzrə hər sətirdə `send_at`, `key` və Kafka-ya göndəriləcək xam `payload` var. Eyni seed və eyni generasiya parametrləri eyni faylı yaradır. Standart axında 10% mesaj zaman sırasından kənara çıxır. Bunların yarısı vaxtında qəbul edilir, yarısı bağlanmış pəncərəyə düşür. Mesajların 1%-i qüsurlu JSON-dur.

```sh
docker compose run --rm --no-deps producer python -m pipeline.producer --replay-only --speed 60
```

`--speed 60` bir dəqiqəlik hadisə vaxtını bir real saniyəyə sıxır. `--speed 0` gözləməni aradan qaldırır. `--seed`, `--count`, `--late-share` və `--malformed-share` generasiyanı idarə edir. `--generate-only` faylı brokerə göndərmədən yaradır.

## Pəncərələr və verilənlər bazası

| Tələbə ID-si mod 3 | Pəncərə | Gecikmə həddi |
|---|---:|---:|
| 0 | 30 s | 10 s |
| 1 | 60 s | 30 s |
| 2 | 120 s | 60 s |

Bu layihədə ID-nin ədədi hissəsi `2026200725` üçün qalıq 2-dir. Pəncərə 120 saniyə, gecikmə həddi 60 saniyədir.

DB ilk istifadədə seçilmiş ayarları saxlayır. Ayarları dəyişdirmək üçün yeni Compose layihə adı seç, məsələn `docker compose -p sensor-final up`. Bu yeni volume-lar yaradır. Replay faylları layihələr arasında eyni `data/` qovluğuna bağlanır, buna görə paralel təcrübələrdə ayrıca `--file` yolları istifadə et.

| Cədvəl | Məzmun |
|---|---|
| `window_results` | Sensor və pəncərə üzrə say, cəm və PostgreSQL-də hesablanan orta |
| `entity_progress` | Hər sensor üzrə görülmüş ən böyük hadisə vaxtı |
| `late_events` | Pəncərə bağlandıqdan sonra gələn etibarlı hadisələr |
| `dead_letters` | Qüsurlu mesajın xam baytları, Kafka mövqeyi və səbəb |
| `processed_messages` | Tranzaksiyada saxlanılan Kafka topic, partition və offset |
| `seen_events` | Yeni Kafka mövqeyinə təkrar göndərilən eyni hadisəni tanımaq üçün ID-lər |
| `pipeline_settings` | Bu DB ilə uyğun pəncərə və gecikmə parametrləri |

Kafka mesajı yenidən çatdıra bilər. Consumer PostgreSQL tranzaksiyasından sonra offset-i təsdiqləyir. Eyni Kafka mövqeyi təkrar gəlsə və ya eyni hadisə ID-si yeni mövqedə göndərilsə, pəncərənin sayı ikinci dəfə artmır. Qüsurlu mesajlar Kafka mövqeyi ilə qeyd olunur. Əlavə izah [dizayn sənədində](DESIGN.md) var.

## Nasazlıq sınağı

Təmiz Compose layihə adından istifadə et ki, DB və Kafka offset-ləri boş olsun.

```sh
docker compose -p p2crash up -d --wait consumer
docker compose -p p2crash stop consumer
docker compose -p p2crash run --rm --no-deps producer python -m pipeline.producer --file data/crash.jsonl --speed 0
docker compose -p p2crash run --rm --no-deps -e CRASH_AFTER_DB_COMMIT=1 consumer
docker compose -p p2crash start consumer
docker compose -p p2crash run --rm --no-deps producer python -m pipeline.verify data/crash.jsonl
```

Dördüncü əmr DB commit-dən sonra prosesi 99 kodu ilə çıxarır. Sonra Kafka əvvəlki consumer-in sessiyasının bitməsini gözləyə bilər. Yenidən başladılan consumer geridə qalan bütün mesajları oxuyandan sonra verifier-i işə sal.

Lokal sınaqda yenidən başladıqdan sonra verifier 84 pəncərəni, 120 gecikmiş hadisəni, 24 qüsurlu mesajı və 2 400 Kafka qeydini təsdiqlədi. Eyni fayl ikinci dəfə göndəriləndə pəncərə nəticələri sabit qaldı. Ardıcıl 50 qüsurlu mesajı izləyən etibarlı oxunuş da emal edildi.

## Sürətin ölçülməsi

```sh
docker compose -p p2bench up -d --wait consumer
docker compose -p p2bench run --rm --no-deps producer python -m pipeline.producer --file data/bench.jsonl --count 12000 --speed 0
docker compose -p p2bench run --rm --no-deps producer python -m pipeline.verify data/bench.jsonl
```

Təmiz Compose layihəsində sürət limiti söndürülür. Bütün mesajlar emal ediləndən sonra verifier ilk və son DB emal qeydlərinin arasındakı müddəti ölçür və bu müddətə düşən hadisə sayını göstərir. Ölçü consumer-in DB üzərindən müşahidə olunan sürətidir və konteynerlərin açılış vaxtını əhatə etmir. Bir consumer ardıcıl işləyir, hər mesaj üçün ayrıca DB tranzaksiyası açır və sinxron Kafka offset commit-i gözləyir. Bu iki şəbəkə və disk əməliyyatının hər mesajda təkrarlanması sürəti məhdudlaşdırır.

Lokal Docker Desktop sınağında, 30 saniyə pəncərə və 10 saniyə gecikmə həddi ilə, 12 000 mesajın DB qeydləri arasındakı müddət 99,927 saniyə oldu. Müşahidə edilən sürət **120,1 mesaj/s** idi. Verifier 402 pəncərəni, 600 gecikmiş hadisəni və 120 qüsurlu mesajı təsdiqlədi.

Tələbə ID-sinə uyğun 120 saniyəlik pəncərə və 60 saniyəlik gecikmə həddi ilə ayrıca sınaqda 2 400 mesaj 21,057 saniyə ərzində emal olundu (**113,9 mesaj/s**). Verifier 24 pəncərəni, 120 gecikmiş hadisəni və 24 qüsurlu mesajı təsdiqlədi.
