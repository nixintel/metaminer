-- Schema created by the pre-Alembic init_db() at commit 864c39a (create_all plus
-- _MIGRATIONS), dumped with pg_dump --schema-only. psql-only lines removed.
-- Used by tests/migrations to check that legacy databases upgrade cleanly.
--
-- PostgreSQL database dump
--



SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: file_submissions; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.file_submissions (
    id integer NOT NULL,
    project_id integer NOT NULL,
    task_id integer,
    original_filename character varying(512) NOT NULL,
    original_path text,
    source_url text,
    http_etag character varying(512),
    http_last_modified character varying(128),
    file_hash_sha256 character varying(64),
    file_size_bytes integer,
    mime_type character varying(255),
    submission_mode character varying(20) NOT NULL,
    retained boolean NOT NULL,
    retained_path text,
    submitted_at timestamp with time zone NOT NULL
);


--
-- Name: file_submissions_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.file_submissions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: file_submissions_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.file_submissions_id_seq OWNED BY public.file_submissions.id;


--
-- Name: filter_group_members; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.filter_group_members (
    group_id integer NOT NULL,
    filter_id integer NOT NULL
);


--
-- Name: filter_groups; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.filter_groups (
    id integer NOT NULL,
    name character varying(255) NOT NULL,
    project_id integer,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: filter_groups_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.filter_groups_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: filter_groups_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.filter_groups_id_seq OWNED BY public.filter_groups.id;


--
-- Name: filters; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.filters (
    id integer NOT NULL,
    name character varying(255) NOT NULL,
    filter_type character varying(20) NOT NULL,
    value text NOT NULL,
    project_id integer,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: filters_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.filters_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: filters_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.filters_id_seq OWNED BY public.filters.id;


--
-- Name: log_entries; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.log_entries (
    id integer NOT NULL,
    level character varying(10) NOT NULL,
    logger_name character varying(255) NOT NULL,
    message text NOT NULL,
    task_id integer,
    submission_id integer,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: log_entries_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.log_entries_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: log_entries_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.log_entries_id_seq OWNED BY public.log_entries.id;


--
-- Name: metadata_filter_matches; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.metadata_filter_matches (
    metadata_id integer NOT NULL,
    filter_id integer NOT NULL,
    matched_at timestamp with time zone NOT NULL
);


--
-- Name: metadata_records; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.metadata_records (
    id integer NOT NULL,
    submission_id integer NOT NULL,
    pdf_variant character varying(20),
    raw_json text NOT NULL,
    exiftool_version character varying(20),
    extracted_at timestamp with time zone NOT NULL,
    file_name text,
    file_type character varying(50),
    file_type_extension character varying(20),
    mime_type character varying(255),
    file_size character varying(50),
    create_date character varying(50),
    modify_date character varying(50),
    author text,
    title text,
    creator_tool text,
    producer text,
    pdf_version character varying(20),
    interesting boolean DEFAULT false NOT NULL,
    interesting_reason text
);


--
-- Name: metadata_records_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.metadata_records_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: metadata_records_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.metadata_records_id_seq OWNED BY public.metadata_records.id;


--
-- Name: projects; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.projects (
    id integer NOT NULL,
    name character varying(255) NOT NULL,
    description text,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: projects_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.projects_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: projects_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.projects_id_seq OWNED BY public.projects.id;


--
-- Name: scheduled_crawls; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.scheduled_crawls (
    id integer NOT NULL,
    project_id integer NOT NULL,
    url text NOT NULL,
    frequency_seconds integer NOT NULL,
    is_active boolean NOT NULL,
    depth_limit integer,
    allowed_file_types text,
    full_download boolean NOT NULL,
    retain_files boolean NOT NULL,
    crawl_images boolean NOT NULL,
    robotstxt_obey boolean,
    allow_cross_domain boolean NOT NULL,
    last_run_at timestamp with time zone,
    next_run_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: scheduled_crawls_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.scheduled_crawls_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: scheduled_crawls_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.scheduled_crawls_id_seq OWNED BY public.scheduled_crawls.id;


--
-- Name: scheduled_telegram_scrapes; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.scheduled_telegram_scrapes (
    id integer NOT NULL,
    project_id integer NOT NULL,
    channel text NOT NULL,
    frequency_seconds integer NOT NULL,
    is_active boolean NOT NULL,
    allowed_file_types text,
    max_file_size_mb integer,
    max_files integer,
    date_range_days integer,
    pdf_mode boolean,
    retain_files boolean NOT NULL,
    deduplicate boolean NOT NULL,
    last_run_at timestamp with time zone,
    next_run_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone NOT NULL
);


--
-- Name: scheduled_telegram_scrapes_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.scheduled_telegram_scrapes_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: scheduled_telegram_scrapes_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.scheduled_telegram_scrapes_id_seq OWNED BY public.scheduled_telegram_scrapes.id;


--
-- Name: tasks; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.tasks (
    id integer NOT NULL,
    project_id integer,
    task_type character varying(20) NOT NULL,
    status character varying(20) NOT NULL,
    celery_task_id character varying(255),
    config_json text,
    files_found integer NOT NULL,
    files_processed integer NOT NULL,
    crawl_failures integer NOT NULL,
    crawl_errors text,
    skipped_duplicates integer NOT NULL,
    error_message text,
    crawl_jobdir text,
    created_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone
);


--
-- Name: tasks_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.tasks_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: tasks_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.tasks_id_seq OWNED BY public.tasks.id;


--
-- Name: telegram_credentials; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.telegram_credentials (
    id integer NOT NULL,
    api_id integer NOT NULL,
    api_hash text NOT NULL,
    created_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone NOT NULL
);


--
-- Name: telegram_credentials_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.telegram_credentials_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: telegram_credentials_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.telegram_credentials_id_seq OWNED BY public.telegram_credentials.id;


--
-- Name: file_submissions id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.file_submissions ALTER COLUMN id SET DEFAULT nextval('public.file_submissions_id_seq'::regclass);


--
-- Name: filter_groups id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_groups ALTER COLUMN id SET DEFAULT nextval('public.filter_groups_id_seq'::regclass);


--
-- Name: filters id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filters ALTER COLUMN id SET DEFAULT nextval('public.filters_id_seq'::regclass);


--
-- Name: log_entries id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.log_entries ALTER COLUMN id SET DEFAULT nextval('public.log_entries_id_seq'::regclass);


--
-- Name: metadata_records id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_records ALTER COLUMN id SET DEFAULT nextval('public.metadata_records_id_seq'::regclass);


--
-- Name: projects id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.projects ALTER COLUMN id SET DEFAULT nextval('public.projects_id_seq'::regclass);


--
-- Name: scheduled_crawls id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_crawls ALTER COLUMN id SET DEFAULT nextval('public.scheduled_crawls_id_seq'::regclass);


--
-- Name: scheduled_telegram_scrapes id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_telegram_scrapes ALTER COLUMN id SET DEFAULT nextval('public.scheduled_telegram_scrapes_id_seq'::regclass);


--
-- Name: tasks id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tasks ALTER COLUMN id SET DEFAULT nextval('public.tasks_id_seq'::regclass);


--
-- Name: telegram_credentials id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.telegram_credentials ALTER COLUMN id SET DEFAULT nextval('public.telegram_credentials_id_seq'::regclass);


--
-- Name: file_submissions file_submissions_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.file_submissions
    ADD CONSTRAINT file_submissions_pkey PRIMARY KEY (id);


--
-- Name: filter_group_members filter_group_members_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_group_members
    ADD CONSTRAINT filter_group_members_pkey PRIMARY KEY (group_id, filter_id);


--
-- Name: filter_groups filter_groups_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_groups
    ADD CONSTRAINT filter_groups_pkey PRIMARY KEY (id);


--
-- Name: filters filters_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filters
    ADD CONSTRAINT filters_pkey PRIMARY KEY (id);


--
-- Name: log_entries log_entries_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.log_entries
    ADD CONSTRAINT log_entries_pkey PRIMARY KEY (id);


--
-- Name: metadata_filter_matches metadata_filter_matches_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_filter_matches
    ADD CONSTRAINT metadata_filter_matches_pkey PRIMARY KEY (metadata_id, filter_id);


--
-- Name: metadata_records metadata_records_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_records
    ADD CONSTRAINT metadata_records_pkey PRIMARY KEY (id);


--
-- Name: projects projects_name_key; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_name_key UNIQUE (name);


--
-- Name: projects projects_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.projects
    ADD CONSTRAINT projects_pkey PRIMARY KEY (id);


--
-- Name: scheduled_crawls scheduled_crawls_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_crawls
    ADD CONSTRAINT scheduled_crawls_pkey PRIMARY KEY (id);


--
-- Name: scheduled_telegram_scrapes scheduled_telegram_scrapes_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_telegram_scrapes
    ADD CONSTRAINT scheduled_telegram_scrapes_pkey PRIMARY KEY (id);


--
-- Name: tasks tasks_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_pkey PRIMARY KEY (id);


--
-- Name: telegram_credentials telegram_credentials_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.telegram_credentials
    ADD CONSTRAINT telegram_credentials_pkey PRIMARY KEY (id);


--
-- Name: ix_fgm_filter_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_fgm_filter_id ON public.filter_group_members USING btree (filter_id);


--
-- Name: ix_file_submissions_crawl_dedup; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_file_submissions_crawl_dedup ON public.file_submissions USING btree (project_id, source_url, file_hash_sha256);


--
-- Name: ix_file_submissions_source_url; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_file_submissions_source_url ON public.file_submissions USING btree (project_id, source_url);


--
-- Name: ix_filter_groups_project_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_filter_groups_project_active ON public.filter_groups USING btree (project_id, is_active);


--
-- Name: ix_filters_project_active; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_filters_project_active ON public.filters USING btree (project_id, is_active);


--
-- Name: ix_log_entries_created_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_log_entries_created_at ON public.log_entries USING btree (created_at);


--
-- Name: ix_log_entries_level; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_log_entries_level ON public.log_entries USING btree (level);


--
-- Name: ix_log_entries_submission_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_log_entries_submission_id ON public.log_entries USING btree (submission_id);


--
-- Name: ix_log_entries_task_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_log_entries_task_id ON public.log_entries USING btree (task_id);


--
-- Name: ix_metadata_records_extracted_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_metadata_records_extracted_at ON public.metadata_records USING btree (extracted_at);


--
-- Name: ix_metadata_records_file_type; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_metadata_records_file_type ON public.metadata_records USING btree (file_type);


--
-- Name: ix_metadata_records_interesting; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_metadata_records_interesting ON public.metadata_records USING btree (interesting) WHERE (interesting = true);


--
-- Name: ix_metadata_records_submission_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_metadata_records_submission_id ON public.metadata_records USING btree (submission_id);


--
-- Name: ix_mfm_filter_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX ix_mfm_filter_id ON public.metadata_filter_matches USING btree (filter_id);


--
-- Name: file_submissions file_submissions_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.file_submissions
    ADD CONSTRAINT file_submissions_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- Name: file_submissions file_submissions_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.file_submissions
    ADD CONSTRAINT file_submissions_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;


--
-- Name: filter_group_members filter_group_members_filter_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_group_members
    ADD CONSTRAINT filter_group_members_filter_id_fkey FOREIGN KEY (filter_id) REFERENCES public.filters(id) ON DELETE CASCADE;


--
-- Name: filter_group_members filter_group_members_group_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_group_members
    ADD CONSTRAINT filter_group_members_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.filter_groups(id) ON DELETE CASCADE;


--
-- Name: filter_groups filter_groups_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filter_groups
    ADD CONSTRAINT filter_groups_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- Name: filters filters_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.filters
    ADD CONSTRAINT filters_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- Name: log_entries log_entries_submission_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.log_entries
    ADD CONSTRAINT log_entries_submission_id_fkey FOREIGN KEY (submission_id) REFERENCES public.file_submissions(id) ON DELETE SET NULL;


--
-- Name: log_entries log_entries_task_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.log_entries
    ADD CONSTRAINT log_entries_task_id_fkey FOREIGN KEY (task_id) REFERENCES public.tasks(id) ON DELETE SET NULL;


--
-- Name: metadata_filter_matches metadata_filter_matches_filter_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_filter_matches
    ADD CONSTRAINT metadata_filter_matches_filter_id_fkey FOREIGN KEY (filter_id) REFERENCES public.filters(id) ON DELETE CASCADE;


--
-- Name: metadata_filter_matches metadata_filter_matches_metadata_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_filter_matches
    ADD CONSTRAINT metadata_filter_matches_metadata_id_fkey FOREIGN KEY (metadata_id) REFERENCES public.metadata_records(id) ON DELETE CASCADE;


--
-- Name: metadata_records metadata_records_submission_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.metadata_records
    ADD CONSTRAINT metadata_records_submission_id_fkey FOREIGN KEY (submission_id) REFERENCES public.file_submissions(id) ON DELETE CASCADE;


--
-- Name: scheduled_crawls scheduled_crawls_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_crawls
    ADD CONSTRAINT scheduled_crawls_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- Name: scheduled_telegram_scrapes scheduled_telegram_scrapes_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.scheduled_telegram_scrapes
    ADD CONSTRAINT scheduled_telegram_scrapes_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- Name: tasks tasks_project_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.tasks
    ADD CONSTRAINT tasks_project_id_fkey FOREIGN KEY (project_id) REFERENCES public.projects(id) ON DELETE CASCADE;


--
-- PostgreSQL database dump complete
--


