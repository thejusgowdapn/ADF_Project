-- Add a collation-compatible hash key for the Mapping Data Flow upsert sink.
IF OBJECT_ID(N'gold.PatientCandidate', N'U') IS NULL
    THROW 51600, 'gold.PatientCandidate must exist before applying this migration.', 1;
GO

IF COL_LENGTH(N'gold.PatientCandidate', N'candidate_key') IS NULL
    ALTER TABLE gold.PatientCandidate
        ADD candidate_key varchar(64) COLLATE SQL_Latin1_General_CP1_CI_AS NULL;
GO

-- The key components are ASCII-constrained identifiers and ISO timestamps, so
-- converting their concatenation to varchar produces the same bytes as UTF-8.
UPDATE gold.PatientCandidate
SET candidate_key = LOWER(CONVERT(varchar(64), HASHBYTES(
    'SHA2_256',
    CONVERT(varchar(max), CONCAT(
        run_id COLLATE SQL_Latin1_General_CP1_CI_AS,
        '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
        CONVERT(varchar(64), fhir_id) COLLATE SQL_Latin1_General_CP1_CI_AS,
        '|' COLLATE SQL_Latin1_General_CP1_CI_AS,
        valid_from_raw COLLATE SQL_Latin1_General_CP1_CI_AS
    ))
), 2))
WHERE candidate_key IS NULL;
GO

IF EXISTS (
    SELECT 1
    FROM sys.columns
    WHERE object_id = OBJECT_ID(N'gold.PatientCandidate')
      AND name = N'candidate_key'
      AND is_nullable = 1
)
    ALTER TABLE gold.PatientCandidate
        ALTER COLUMN candidate_key varchar(64) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'gold.PatientCandidate')
      AND name = N'UQ_PatientCandidate_CandidateKey'
)
    CREATE UNIQUE INDEX UQ_PatientCandidate_CandidateKey
        ON gold.PatientCandidate(candidate_key);
GO
