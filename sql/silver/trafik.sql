.pager off
-- Oturum 4 ödevi | Trafik silver tablosu

-- Adım 1: İki Şubat gününün API dosyalarını tipli görünümde oku.
CREATE OR REPLACE VIEW trafik_api AS
SELECT r.DATE_TIME::TIMESTAMP AS DATE_TIME,
       r.GEOHASH,
       r.LATITUDE::DOUBLE AS LATITUDE,
       r.LONGITUDE::DOUBLE AS LONGITUDE,
       r.MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
       r.MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
       r.AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
       r.NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
       parse_filename(filename) AS _kaynak_dosya,
       strptime(
           left(parse_filename(filename), 16),
           '%Y-%m-%dT%H-%M'
       ) AS _cekim_zamani
FROM (
    SELECT unnest(result.records) AS r, filename
    FROM read_json(
        [
            'veri/api/trafik_1_subat/*.json',
            'veri/api/trafik_2_subat/*.json'
        ],
        filename = true
    )
);

-- Adım 2: Silver tabloyu yalnızca yoksa kur; mevcut tabloyu silme.
CREATE TABLE IF NOT EXISTS lake.silver.trafik (
    DATE_TIME TIMESTAMP,
    GEOHASH VARCHAR,
    LATITUDE DOUBLE,
    LONGITUDE DOUBLE,
    MINIMUM_SPEED BIGINT,
    MAXIMUM_SPEED BIGINT,
    AVERAGE_SPEED BIGINT,
    NUMBER_OF_VEHICLES BIGINT,
    _kaynak_dosya VARCHAR,
    _cekim_zamani TIMESTAMP
)
PARTITIONED BY (month(DATE_TIME));

-- Adım 3: Bronze tablosundaki Ocak dosyasını geçmiş yükleme olarak ekle.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT DATE_TIME,
           GEOHASH,
           LATITUDE,
           LONGITUDE,
           MINIMUM_SPEED,
           MAXIMUM_SPEED,
           AVERAGE_SPEED,
           NUMBER_OF_VEHICLES,
           _kaynak_dosya,
           _yukleme_zamani::TIMESTAMP AS _cekim_zamani
    FROM lake.bronze.trafik
    WHERE _kaynak_dosya = 'trafik_2024_01.csv.gz'
    QUALIFY row_number() OVER (
        PARTITION BY DATE_TIME, GEOHASH
        ORDER BY _yukleme_zamani DESC
    ) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME
AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani
    THEN UPDATE SET
        LATITUDE = k.LATITUDE,
        LONGITUDE = k.LONGITUDE,
        MINIMUM_SPEED = k.MINIMUM_SPEED,
        MAXIMUM_SPEED = k.MAXIMUM_SPEED,
        AVERAGE_SPEED = k.AVERAGE_SPEED,
        NUMBER_OF_VEHICLES = k.NUMBER_OF_VEHICLES,
        _kaynak_dosya = k._kaynak_dosya,
        _cekim_zamani = k._cekim_zamani
WHEN NOT MATCHED
    THEN INSERT (
        DATE_TIME, GEOHASH, LATITUDE, LONGITUDE,
        MINIMUM_SPEED, MAXIMUM_SPEED, AVERAGE_SPEED,
        NUMBER_OF_VEHICLES, _kaynak_dosya, _cekim_zamani
    )
    VALUES (
        k.DATE_TIME, k.GEOHASH, k.LATITUDE, k.LONGITUDE,
        k.MINIMUM_SPEED, k.MAXIMUM_SPEED, k.AVERAGE_SPEED,
        k.NUMBER_OF_VEHICLES, k._kaynak_dosya, k._cekim_zamani
    );

-- Adım 4: API'de aynı ölçüm birden fazla çekimde varsa son çekim kazansın.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT *
    FROM trafik_api
    QUALIFY row_number() OVER (
        PARTITION BY DATE_TIME, GEOHASH
        ORDER BY _cekim_zamani DESC, _kaynak_dosya DESC
    ) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME
AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani
    THEN UPDATE SET
        LATITUDE = k.LATITUDE,
        LONGITUDE = k.LONGITUDE,
        MINIMUM_SPEED = k.MINIMUM_SPEED,
        MAXIMUM_SPEED = k.MAXIMUM_SPEED,
        AVERAGE_SPEED = k.AVERAGE_SPEED,
        NUMBER_OF_VEHICLES = k.NUMBER_OF_VEHICLES,
        _kaynak_dosya = k._kaynak_dosya,
        _cekim_zamani = k._cekim_zamani
WHEN NOT MATCHED
    THEN INSERT (
        DATE_TIME, GEOHASH, LATITUDE, LONGITUDE,
        MINIMUM_SPEED, MAXIMUM_SPEED, AVERAGE_SPEED,
        NUMBER_OF_VEHICLES, _kaynak_dosya, _cekim_zamani
    )
    VALUES (
        k.DATE_TIME, k.GEOHASH, k.LATITUDE, k.LONGITUDE,
        k.MINIMUM_SPEED, k.MAXIMUM_SPEED, k.AVERAGE_SPEED,
        k.NUMBER_OF_VEHICLES, k._kaynak_dosya, k._cekim_zamani
    );

-- Adım 5: Ocak, 1 Şubat ve 2 Şubat için satır ve araç toplamı.
SELECT CASE
           WHEN month(DATE_TIME) = 1 THEN 'Ocak'
           ELSE day(DATE_TIME)::VARCHAR || ' Şubat'
       END AS donem,
       count(*) AS satir,
       sum(NUMBER_OF_VEHICLES) AS arac
FROM lake.silver.trafik
GROUP BY ALL
ORDER BY min(DATE_TIME);

SELECT count(*) AS snapshot
FROM iceberg_snapshots('lake.silver.trafik');