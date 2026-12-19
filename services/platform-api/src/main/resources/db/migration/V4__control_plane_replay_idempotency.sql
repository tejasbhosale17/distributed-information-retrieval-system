ALTER TABLE ingestion_jobs
    ADD COLUMN replayed_by_job_id uuid REFERENCES ingestion_jobs(id);
