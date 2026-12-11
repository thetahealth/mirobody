-- 31_medications.sql: medications, an entity rather than a time series.
--
--   th_medication_plan     what is taken, on what schedule (RxNorm codes)
--   th_medication_course   a period during which a plan was followed
--   th_dose_event          what actually happened: taken or skipped
--   th_override            a correction as a layer over any record, never an edit
--
-- Column names are the field names of `mirobody.kernel.meds`. Nothing derived
-- is stored: due, missed and adherence are computed at read time. The drug
-- name, strength and a skip reason are encrypted; `concept_key` (a code list
-- or a hash) is the key everything joins on. See docs/medications.md.

CREATE TABLE IF NOT EXISTS th_medication_plan (
    plan_id           varchar(200) PRIMARY KEY,
    user_id           varchar(200) NOT NULL,
    concept_key       varchar(200) NOT NULL,          -- rxnorm:<codes> | text:<hash> — never a name
    concept_text      text,                           -- ENCRYPTED: the name as the person wrote it
    concept_strength  text,                           -- ENCRYPTED
    concept_form      varchar(100) DEFAULT '',
    codes             jsonb DEFAULT '[]'::jsonb,      -- [{system, code, display, tty}]
    schedule          jsonb NOT NULL DEFAULT '[]'::jsonb,
    start_date        date NOT NULL,
    end_date          date,
    status            varchar(32) NOT NULL DEFAULT 'active',   -- active | stopped | entered_in_error
    classification    varchar(100) DEFAULT '',
    confirmed         boolean NOT NULL DEFAULT true,
    order_id          varchar(200) DEFAULT '',
    source            varchar(100) DEFAULT '',
    source_record_id  varchar(200) DEFAULT '',
    stopped_on        date,
    create_time       timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    update_time       timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    person_changed_at timestamp with time zone,
    deleted           integer NOT NULL DEFAULT 0
);

-- ENCRYPTED: each instruction's own words ("饭后", "with food"), a JSON list
-- in schedule order. `schedule` holds only structure, so the words a parser
-- could not turn into structure had nowhere to go and were dropped.
ALTER TABLE th_medication_plan ADD COLUMN IF NOT EXISTS instructions_text text;

-- When the person, or a member they granted write access, last changed the
-- plan: corrected, confirmed, stopped, resumed or removed it. NULL while the
-- plan is as an import wrote it, and only then may a re-import of the same
-- record rewrite it (`PostgresMedicationStore.put`). Without it a re-import
-- of an Apple clinical record put back every plan the person had stopped,
-- corrected or removed.
ALTER TABLE th_medication_plan ADD COLUMN IF NOT EXISTS person_changed_at timestamp with time zone;

CREATE INDEX IF NOT EXISTS idx_th_medication_plan_user
    ON th_medication_plan (user_id, status) WHERE deleted = 0;
CREATE INDEX IF NOT EXISTS idx_th_medication_plan_concept
    ON th_medication_plan (user_id, concept_key) WHERE deleted = 0;

-- A period during which a plan was followed (OMOP `drug_exposure`). Closed by
-- a stop, a supersede or the plan's own end; an OPEN course has end_date NULL
-- and whoever exports it materialises it at today in the subject's zone.
CREATE TABLE IF NOT EXISTS th_medication_course (
    course_id    varchar(200) PRIMARY KEY,
    plan_id      varchar(200) NOT NULL,
    user_id      varchar(200) NOT NULL,
    order_id     varchar(200) DEFAULT '',
    start_date   date NOT NULL,
    end_date     date,
    closed_by    varchar(32),                          -- stopped | superseded | completed | entered_in_error | NULL while open
    create_time  timestamp with time zone DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_th_medication_course_plan
    ON th_medication_course (plan_id, start_date);

-- A plan stopped or removed before `person_changed_at` existed. Only a stop
-- or a removal leaves a closed course or `entered_in_error`, and both set the
-- column now, so after one start this updates nothing. `update_time` is the
-- plan's last write, the nearest date the table holds. A correction or a
-- confirmation made before the column existed left nothing that tells it
-- from an import, and is not recovered.
UPDATE th_medication_plan p SET person_changed_at = p.update_time
WHERE p.person_changed_at IS NULL AND (
    p.status = 'entered_in_error'
    OR EXISTS (SELECT 1 FROM th_medication_course c WHERE c.plan_id = p.plan_id AND c.closed_by IS NOT NULL)
);

-- What actually happened. Only `taken` and `skipped` are ever stored — the
-- other four states of a dose are derived from the clock.
CREATE TABLE IF NOT EXISTS th_dose_event (
    event_id     varchar(200) PRIMARY KEY,
    plan_id      varchar(200) NOT NULL,
    user_id      varchar(200) NOT NULL,
    status       varchar(32) NOT NULL,                 -- taken | skipped
    taken_at_ms  bigint NOT NULL,
    tz           varchar(64) NOT NULL DEFAULT 'UTC',
    local_date   date NOT NULL,                        -- the event's day in `tz`, for the log view
    slot_date    date,                                 -- the three parts of DoseSlot.key, or NULL
    slot_name    varchar(64),                          --   for an unscheduled intake
    dose_value   double precision,
    dose_unit    varchar(32) DEFAULT '',
    recorded_by  varchar(32) NOT NULL DEFAULT 'user',  -- user | caregiver | device | import
    reason       text,                                 -- ENCRYPTED: the person's words
    create_time  timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    deleted      integer NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_th_dose_event_user_day
    ON th_dose_event (user_id, local_date) WHERE deleted = 0;
CREATE INDEX IF NOT EXISTS idx_th_dose_event_slot
    ON th_dose_event (plan_id, slot_date, slot_name) WHERE deleted = 0;

-- A correction is a LAYER, never an edit. The original row is never rewritten:
-- a reader replays the overrides for a target on top of it (`mirobody.kernel.overlay`),
-- and a deletion is an override too (`tombstone`). That is what makes "who
-- changed this, when, and what did it say before" answerable at all.
CREATE TABLE IF NOT EXISTS th_override (
    override_id  varchar(200) PRIMARY KEY,
    user_id      varchar(200) NOT NULL,
    target_kind  varchar(64) NOT NULL,                 -- medication_plan | dose_event | reading
    target_id    varchar(200) NOT NULL,
    field        varchar(100) NOT NULL,                -- 'deleted' is the tombstone
    value        text,                                 -- ENCRYPTED: JSON, whatever the field holds
    actor        varchar(200) NOT NULL DEFAULT '',     -- opaque: "user:…", "reviewer:…", "system"
    at_ms        bigint NOT NULL,
    seq          integer NOT NULL DEFAULT 0,           -- ties between two edits in one millisecond
    reason       text,                                 -- ENCRYPTED
    create_time  timestamp with time zone DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_th_override_target
    ON th_override (target_kind, target_id, at_ms, seq);
CREATE INDEX IF NOT EXISTS idx_th_override_user
    ON th_override (user_id, at_ms);
