MERGE INTO DIM_PERSON target
USING (
    SELECT ? AS PERSON_UID, ? AS NAME, ? AS DESK, ? AS REGION, ? AS ACTIVE
    FROM DUAL
) source
ON (target."UID" = source.PERSON_UID)
WHEN MATCHED THEN UPDATE SET
    target.NAME = source.NAME,
    target.DESK = source.DESK,
    target.REGION = source.REGION,
    target.ACTIVE = source.ACTIVE
WHEN NOT MATCHED THEN INSERT ("UID", NAME, DESK, REGION, ACTIVE)
    VALUES (source.PERSON_UID, source.NAME, source.DESK, source.REGION, source.ACTIVE)