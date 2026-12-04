ALTER TABLE gold.dataset_publication DROP CONSTRAINT IF EXISTS dataset_publication_pkey;
ALTER TABLE gold.dataset_publication
    ADD CONSTRAINT dataset_publication_pkey PRIMARY KEY (dataset, publication);
