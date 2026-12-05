# Dizayn qərarları

## 1. Kafka partition sayı, açar və sıra

Bir broker üzərində üç partition yaradılır. Bu, altı sensoru bölüşdürməyə və lazım olduqda üç consumer-ə qədər paralelləşdirməyə imkan verir. Yük payı açarların hash nəticəsindən asılıdır. Producer `entity_id` dəyərini açar kimi göndərir. Partition sayı sabit qalanda eyni sensorun bütün mesajları eyni partition-a düşür. Kafka həmin partition-da göndərilmə sırasını qoruyur. Simulyatorun bilərəkdən gecikdirdiyi oxunuşların hadisə vaxtı bu sıradan fərqlənə bilər.

Fayllar: [compose.yaml](compose.yaml) xidmət `topic-init`, [pipeline/producer.py](pipeline/producer.py) funksiyalar `generate` və `replay`.

## 2. DB commit-dən sonra consumer dayanarsa

`persist()` tranzaksiyası Kafka mövqeyini nəticə ilə birlikdə saxlayır. İlk `INSERT INTO processed_messages ... ON CONFLICT DO NOTHING RETURNING 1` sorğusu eyni mövqeyin təkrar emalının qarşısını alır. Consumer tranzaksiyadan qayıdandan sonra Kafka offset-ini commit edir. Arada dayanarsa, restart zamanı Kafka həmin mesajı yenidən göndərir. DB-dəki qeyd tapılır və eyni say ikinci dəfə artırılmadan offset təsdiqlənir. DB commit-dən əvvəlki nasazlıqda tranzaksiya geri alınır və təkrar emal nəticəni bir dəfə yazır.

Fayllar: [pipeline/consumer.py](pipeline/consumer.py) funksiyalar `persist` və `main`, [migrations/001_pipeline.sql](migrations/001_pipeline.sql) cədvəl `processed_messages`.

## 3. Pəncərənin bağlanması

Pəncərə UTC Unix saniyələri ilə `[start, end)` intervalıdır. Hər sensorun watermark-ı görülmüş ən böyük etibarlı hadisə vaxtından gecikmə həddi çıxılmaqla hesablanır. `watermark >= end` olduqda pəncərə bağlanır. Bu həddən əvvəl gələn hadisə öz pəncərəsinin sayını və cəmini yeniləyir. Həddə çatdıqdan sonra həmin pəncərəyə gələn hadisə `late_events` cədvəlinə yazılır. Sensor dayanarsa, onun watermark-ı yeni hadisə gələnədək irəliləmir. Hazırkı nəticələr buna baxmayaraq dərhal DB-də görünür.

Fayllar: [pipeline/windowing.py](pipeline/windowing.py) funksiya `classify`, [pipeline/consumer.py](pipeline/consumer.py) `entity_progress` və `late_events` yazıları.

## 4. Çatdırılma təminatı

Kafka-dan oxuma ən azı bir dəfədir. PostgreSQL-də tranzaksiya və Kafka mövqe açarı hər qeydə alınmış mesajın nəticəyə təsirini bir dəfə ilə məhdudlaşdırır. Hadisə ID-si fərqli offset-lərə yenidən göndərilən etibarlı oxunuşları da tanıyır. Bu təminat Kafka və PostgreSQL volume-larının saxlanmasına və topic-in eyni Kafka log-u kimi qalmasına əsaslanır. Broker nasazlığına qarşı daha güclü davamlılıq üçün üç broker üzərində replication factor 3, `min.insync.replicas=2` və producer-də `acks=all` tətbiq edərdim. PostgreSQL üçün ehtiyat nüsxə və replikasiya əlavə etmək ayrıca saxlama riski azaldar.

Fayllar: [pipeline/consumer.py](pipeline/consumer.py) funksiyalar `persist` və `main`, [pipeline/producer.py](pipeline/producer.py) funksiyası `replay`, [compose.yaml](compose.yaml).
