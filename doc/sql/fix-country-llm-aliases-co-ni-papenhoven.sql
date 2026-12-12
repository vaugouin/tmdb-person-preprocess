-- Fix three country aliases a model wrote wrongly on 2026-12-11, and the persons they served.
--
-- tmdb-person-preprocess 1.0.12 asks Claude for the country of a place of birth the dictionary
-- does not know, and appends a valid answer to T_WC_COUNTRY.COUNTRY_ALIASES. The model only sees
-- the text after the last comma, so it read two US-state or country abbreviations as ISO codes,
-- and it placed a Dutch village in Belgium. check-country-llm-aliases.sql (result of 2026-12-12)
-- showed one person behind each:
--
--   'co'         written as CO (Colombia)  "Ridgway, CO" is Colorado       -> moved to US
--   'ni'         written as NI (Nicaragua) "Ogoja, Cross Rivers State, Ni"  -> removed
--                                          is Nigeria, but 'ni' alone could also be Northern
--                                          Ireland or Nicaragua, so no country keeps it
--   'papenhoven' written as BE (Belgium)   Papenhoven is a village of Dutch Limburg
--                                          (Sittard-Geleen)                -> moved to NL
--
-- The person rows are corrected here too, because the next incremental run does not read them
-- (their TIM_UPDATED has not moved). Their TIM_UPDATED is kept as it is: tmdb-crawler refreshes
-- persons by TIM_UPDATED, and stamping it would mark them as freshly crawled. The person born
-- in Ogoja gets an empty country, the value every later full pass will compute without the
-- alias; the lasting fix for that one is to complete the place of birth on TMDb.
--
-- 1.0.14 no longer sends a one- or two-letter fragment to the model, so these answers cannot
-- come back. Writes on T_WC_COUNTRY and T_WC_TMDB_PERSON: run by Philippe with
-- runsqlvaugouindb.sh. Expected: 5 country rows (CO, US, NI, BE, NL) and 3 person rows changed.

-- Before
SELECT ID_COUNTRY, COUNTRY_CODE, COUNTRY_NAME_EN, CHAR_LENGTH(COUNTRY_ALIASES) AS ALIASES_LENGTH,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|co|%' AS HAS_CO,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|ni|%' AS HAS_NI,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|papenhoven|%' AS HAS_PAPENHOVEN
FROM T_WC_COUNTRY
WHERE COUNTRY_CODE IN ('CO', 'US', 'NI', 'BE', 'NL') AND DELETED = 0
ORDER BY COUNTRY_CODE;

SELECT ID_PERSON, NAME, PLACE_OF_BIRTH, COUNTRY_OF_BIRTH_LONG, COUNTRY_OF_BIRTH, TIM_UPDATED
FROM T_WC_TMDB_PERSON
WHERE COUNTRY_OF_BIRTH_LONG IN ('co', 'ni', 'papenhoven')
ORDER BY COUNTRY_OF_BIRTH_LONG, ID_PERSON;

START TRANSACTION;

-- 'co': out of Colombia, into the United States
UPDATE T_WC_COUNTRY
SET COUNTRY_ALIASES = TRIM(BOTH '|' FROM REPLACE(CONCAT('|', COUNTRY_ALIASES, '|'), '|co|', '|')),
    TIM_UPDATED = NOW()
WHERE COUNTRY_CODE = 'CO' AND DELETED = 0
  AND CONCAT('|', COUNTRY_ALIASES, '|') LIKE '%|co|%';

UPDATE T_WC_COUNTRY
SET COUNTRY_ALIASES = CONCAT_WS('|', NULLIF(COUNTRY_ALIASES, ''), 'co'),
    TIM_UPDATED = NOW()
WHERE COUNTRY_CODE = 'US' AND DELETED = 0
  AND CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') NOT LIKE '%|co|%';

-- 'ni': out of Nicaragua, into no country
UPDATE T_WC_COUNTRY
SET COUNTRY_ALIASES = TRIM(BOTH '|' FROM REPLACE(CONCAT('|', COUNTRY_ALIASES, '|'), '|ni|', '|')),
    TIM_UPDATED = NOW()
WHERE COUNTRY_CODE = 'NI' AND DELETED = 0
  AND CONCAT('|', COUNTRY_ALIASES, '|') LIKE '%|ni|%';

-- 'papenhoven': out of Belgium, into the Netherlands
UPDATE T_WC_COUNTRY
SET COUNTRY_ALIASES = TRIM(BOTH '|' FROM REPLACE(CONCAT('|', COUNTRY_ALIASES, '|'), '|papenhoven|', '|')),
    TIM_UPDATED = NOW()
WHERE COUNTRY_CODE = 'BE' AND DELETED = 0
  AND CONCAT('|', COUNTRY_ALIASES, '|') LIKE '%|papenhoven|%';

UPDATE T_WC_COUNTRY
SET COUNTRY_ALIASES = CONCAT_WS('|', NULLIF(COUNTRY_ALIASES, ''), 'papenhoven'),
    TIM_UPDATED = NOW()
WHERE COUNTRY_CODE = 'NL' AND DELETED = 0
  AND CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') NOT LIKE '%|papenhoven|%';

-- The persons these aliases served, TIM_UPDATED left untouched
UPDATE T_WC_TMDB_PERSON SET COUNTRY_OF_BIRTH = 'US', TIM_UPDATED = TIM_UPDATED
WHERE COUNTRY_OF_BIRTH_LONG = 'co' AND COUNTRY_OF_BIRTH = 'CO';

UPDATE T_WC_TMDB_PERSON SET COUNTRY_OF_BIRTH = '', TIM_UPDATED = TIM_UPDATED
WHERE COUNTRY_OF_BIRTH_LONG = 'ni' AND COUNTRY_OF_BIRTH = 'NI';

UPDATE T_WC_TMDB_PERSON SET COUNTRY_OF_BIRTH = 'NL', TIM_UPDATED = TIM_UPDATED
WHERE COUNTRY_OF_BIRTH_LONG = 'papenhoven' AND COUNTRY_OF_BIRTH = 'BE';

COMMIT;

-- After: HAS_CO only on US, HAS_NI nowhere, HAS_PAPENHOVEN only on NL; persons US, empty, NL
SELECT ID_COUNTRY, COUNTRY_CODE, COUNTRY_NAME_EN, CHAR_LENGTH(COUNTRY_ALIASES) AS ALIASES_LENGTH,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|co|%' AS HAS_CO,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|ni|%' AS HAS_NI,
       CONCAT('|', IFNULL(COUNTRY_ALIASES, ''), '|') LIKE '%|papenhoven|%' AS HAS_PAPENHOVEN
FROM T_WC_COUNTRY
WHERE COUNTRY_CODE IN ('CO', 'US', 'NI', 'BE', 'NL') AND DELETED = 0
ORDER BY COUNTRY_CODE;

SELECT ID_PERSON, NAME, PLACE_OF_BIRTH, COUNTRY_OF_BIRTH_LONG, COUNTRY_OF_BIRTH, TIM_UPDATED
FROM T_WC_TMDB_PERSON
WHERE COUNTRY_OF_BIRTH_LONG IN ('co', 'ni', 'papenhoven')
ORDER BY COUNTRY_OF_BIRTH_LONG, ID_PERSON;
