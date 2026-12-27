-- graphops isolated schema for PostgreSQL / Supabase Postgres
-- Provides LangGraph checkpoint storage, hybrid pgvector HNSW + tsvector GIN RRF search,
-- order ledger storage, workspace-scoped fail-closed RLS, and rate limiting.

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA extensions;

-- 1. Visitor workspace registry
CREATE TABLE IF NOT EXISTS public.graphops_workspaces (
  workspace_id text PRIMARY KEY,
  label text NOT NULL DEFAULT 'Operations Workspace',
  created_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now()
);

-- 2. Graph execution threads (supports time-travel fork lineage)
CREATE TABLE IF NOT EXISTS public.graphops_threads (
  thread_id text PRIMARY KEY,
  workspace_id text NOT NULL,
  title text NOT NULL,
  scenario_key text,
  status text NOT NULL CHECK (status IN ('running', 'interrupted', 'completed', 'failed')),
  outcome text,
  current_node text NOT NULL DEFAULT '__start__',
  step_count integer NOT NULL DEFAULT 0 CHECK (step_count >= 0),
  parent_thread_id text,
  parent_checkpoint_id text,
  fork_from_node text,
  initial_message text NOT NULL,
  order_id text,
  execution_mode text NOT NULL DEFAULT 'deterministic',
  final_response text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_graphops_threads_ws_updated
  ON public.graphops_threads (workspace_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_graphops_threads_parent
  ON public.graphops_threads (workspace_id, parent_thread_id)
  WHERE parent_thread_id IS NOT NULL;

-- 3. LangGraph checkpoints (typed serde payload + JSON snapshot for inspection and diffs)
CREATE TABLE IF NOT EXISTS public.graphops_checkpoints (
  workspace_id text NOT NULL,
  thread_id text NOT NULL,
  checkpoint_ns text NOT NULL DEFAULT '',
  checkpoint_id text NOT NULL,
  parent_checkpoint_id text,
  node_name text NOT NULL DEFAULT '__start__',
  step_index integer NOT NULL DEFAULT 0 CHECK (step_index >= 0),
  checkpoint_type text NOT NULL DEFAULT 'msgpack',
  checkpoint_b64 text NOT NULL DEFAULT '',
  metadata_type text NOT NULL DEFAULT 'msgpack',
  metadata_b64 text NOT NULL DEFAULT '',
  state_json jsonb NOT NULL DEFAULT '{}'::jsonb,
  pending_interrupt jsonb,
  duration_ms integer NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, thread_id, checkpoint_ns, checkpoint_id)
);

CREATE INDEX IF NOT EXISTS idx_graphops_checkpoints_thread_step
  ON public.graphops_checkpoints (workspace_id, thread_id, step_index ASC, created_at ASC);

-- 4. LangGraph pending writes tied to a checkpoint
CREATE TABLE IF NOT EXISTS public.graphops_writes (
  workspace_id text NOT NULL,
  thread_id text NOT NULL,
  checkpoint_ns text NOT NULL DEFAULT '',
  checkpoint_id text NOT NULL,
  task_id text NOT NULL,
  idx integer NOT NULL,
  channel text NOT NULL,
  value_type text NOT NULL DEFAULT 'msgpack',
  value_b64 text NOT NULL DEFAULT '',
  task_path text NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
);

-- 5. Hybrid policy RAG corpus (pgvector HNSW + PostgreSQL tsvector GIN)
CREATE TABLE IF NOT EXISTS public.graphops_policy_chunks (
  id text PRIMARY KEY,
  workspace_id text NOT NULL,
  policy_code text NOT NULL,
  title text NOT NULL,
  content text NOT NULL,
  category text NOT NULL,
  policy_window_days integer NOT NULL DEFAULT 30 CHECK (policy_window_days >= 0),
  auto_limit_cents integer NOT NULL DEFAULT 5000 CHECK (auto_limit_cents >= 0),
  embedding extensions.vector(384) NOT NULL,
  tsv tsvector GENERATED ALWAYS AS (
    setweight(to_tsvector('english', coalesce(policy_code, '')), 'A') ||
    setweight(to_tsvector('english', coalesce(title, '')), 'A') ||
    setweight(to_tsvector('english', coalesce(category, '')), 'B') ||
    setweight(to_tsvector('english', coalesce(content, '')), 'C')
  ) STORED,
  is_seeded boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, policy_code)
);

CREATE INDEX IF NOT EXISTS idx_graphops_policy_hnsw
  ON public.graphops_policy_chunks
  USING hnsw (embedding extensions.vector_cosine_ops)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX IF NOT EXISTS idx_graphops_policy_tsv_gin
  ON public.graphops_policy_chunks
  USING gin (tsv);

CREATE INDEX IF NOT EXISTS idx_graphops_policy_ws
  ON public.graphops_policy_chunks (workspace_id, category);

-- 6. Domain order ledger used by deterministic LangGraph tool lookups
CREATE TABLE IF NOT EXISTS public.graphops_orders (
  workspace_id text NOT NULL,
  order_id text NOT NULL,
  customer_name text NOT NULL,
  customer_tier text NOT NULL CHECK (customer_tier IN ('standard', 'plus', 'vip', 'enterprise')),
  total_cents integer NOT NULL CHECK (total_cents >= 0),
  delivered_days_ago integer NOT NULL CHECK (delivered_days_ago >= 0),
  status text NOT NULL CHECK (status IN ('delivered', 'in_transit', 'delayed', 'disputed', 'refunded')),
  prior_refunds_90d integer NOT NULL DEFAULT 0 CHECK (prior_refunds_90d >= 0),
  sku_summary text NOT NULL,
  region text NOT NULL DEFAULT 'US-EAST',
  is_seeded boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, order_id)
);

CREATE INDEX IF NOT EXISTS idx_graphops_orders_ws
  ON public.graphops_orders (workspace_id, order_id);

-- 7. Rate limiting buckets (hashed IP + global counters)
CREATE TABLE IF NOT EXISTS public.graphops_rate_limits (
  bucket_key text PRIMARY KEY,
  request_count integer NOT NULL DEFAULT 0,
  window_reset_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- Enable Row-Level Security on every table
ALTER TABLE public.graphops_workspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_threads ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_checkpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_writes ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_policy_chunks ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_rate_limits ENABLE ROW LEVEL SECURITY;

-- Grants for PostgREST roles (RLS governs row visibility strictly)
GRANT SELECT, INSERT, UPDATE ON public.graphops_workspaces TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_threads TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_checkpoints TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_writes TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_policy_chunks TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_orders TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE ON public.graphops_rate_limits TO anon, authenticated;

-- Strict workspace-scoped fail-closed RLS policies
DROP POLICY IF EXISTS graphops_workspaces_select ON public.graphops_workspaces;
CREATE POLICY graphops_workspaces_select ON public.graphops_workspaces
  FOR SELECT TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_workspaces_insert ON public.graphops_workspaces;
CREATE POLICY graphops_workspaces_insert ON public.graphops_workspaces
  FOR INSERT TO anon, authenticated
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_workspaces_update ON public.graphops_workspaces;
CREATE POLICY graphops_workspaces_update ON public.graphops_workspaces
  FOR UPDATE TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_threads_all ON public.graphops_threads;
CREATE POLICY graphops_threads_all ON public.graphops_threads
  FOR ALL TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_checkpoints_all ON public.graphops_checkpoints;
CREATE POLICY graphops_checkpoints_all ON public.graphops_checkpoints
  FOR ALL TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_writes_all ON public.graphops_writes;
CREATE POLICY graphops_writes_all ON public.graphops_writes
  FOR ALL TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_policy_select ON public.graphops_policy_chunks;
CREATE POLICY graphops_policy_select ON public.graphops_policy_chunks
  FOR SELECT TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_policy_insert ON public.graphops_policy_chunks;
CREATE POLICY graphops_policy_insert ON public.graphops_policy_chunks
  FOR INSERT TO anon, authenticated
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_policy_update ON public.graphops_policy_chunks;
CREATE POLICY graphops_policy_update ON public.graphops_policy_chunks
  FOR UPDATE TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_policy_delete ON public.graphops_policy_chunks;
CREATE POLICY graphops_policy_delete ON public.graphops_policy_chunks
  FOR DELETE TO anon, authenticated
  USING (
    is_seeded = false
    AND workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), ''))
  );

DROP POLICY IF EXISTS graphops_orders_select ON public.graphops_orders;
CREATE POLICY graphops_orders_select ON public.graphops_orders
  FOR SELECT TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_orders_insert ON public.graphops_orders;
CREATE POLICY graphops_orders_insert ON public.graphops_orders
  FOR INSERT TO anon, authenticated
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_orders_update ON public.graphops_orders;
CREATE POLICY graphops_orders_update ON public.graphops_orders
  FOR UPDATE TO anon, authenticated
  USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
  WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));

DROP POLICY IF EXISTS graphops_orders_delete ON public.graphops_orders;
CREATE POLICY graphops_orders_delete ON public.graphops_orders
  FOR DELETE TO anon, authenticated
  USING (
    is_seeded = false
    AND workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), ''))
  );

DROP POLICY IF EXISTS graphops_rate_limits_rw ON public.graphops_rate_limits;
CREATE POLICY graphops_rate_limits_rw ON public.graphops_rate_limits
  FOR ALL TO anon, authenticated
  USING (bucket_key = (SELECT NULLIF(current_setting('app.rate_bucket', true), '')))
  WITH CHECK (bucket_key = (SELECT NULLIF(current_setting('app.rate_bucket', true), '')));

-- RPC 1: Register or touch a workspace
CREATE OR REPLACE FUNCTION public.graphops_ensure_workspace(p_workspace_id text)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_workspaces (workspace_id, created_at, last_seen_at)
  VALUES (p_workspace_id, now(), now())
  ON CONFLICT (workspace_id) DO UPDATE SET last_seen_at = now();
END;
$$;

-- RPC 2: Hybrid pgvector HNSW + PostgreSQL tsvector GIN search with Reciprocal Rank Fusion (k=60)
CREATE OR REPLACE FUNCTION public.graphops_hybrid_policy_search(
  p_workspace_id text,
  p_query_text text,
  p_query_embedding extensions.vector(384),
  p_limit integer DEFAULT 5,
  p_rrf_k integer DEFAULT 60
)
RETURNS TABLE (
  id text,
  policy_code text,
  title text,
  content text,
  category text,
  policy_window_days integer,
  auto_limit_cents integer,
  cosine_score double precision,
  fts_rank double precision,
  vector_pos integer,
  fts_pos integer,
  rrf_score double precision,
  is_seeded boolean
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_limit integer := LEAST(GREATEST(p_limit, 1), 20);
  v_k integer := GREATEST(p_rrf_k, 1);
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);

  RETURN QUERY
  WITH vec_ranked AS (
    SELECT
      p.id,
      GREATEST(0.0, LEAST(1.0, (1.0 - (p.embedding <=> p_query_embedding))::double precision)) AS cos_val,
      ROW_NUMBER() OVER (ORDER BY (p.embedding <=> p_query_embedding) ASC, p.policy_code ASC)::integer AS r_vec
    FROM public.graphops_policy_chunks p
    WHERE p.workspace_id = p_workspace_id
    ORDER BY (p.embedding <=> p_query_embedding) ASC
    LIMIT 40
  ),
  fts_raw AS (
    SELECT
      p.id,
      ts_rank_cd(p.tsv, plainto_tsquery('english', coalesce(p_query_text, '')))::double precision AS fts_val
    FROM public.graphops_policy_chunks p
    WHERE p.workspace_id = p_workspace_id
      AND length(trim(coalesce(p_query_text, ''))) > 0
      AND p.tsv @@ plainto_tsquery('english', coalesce(p_query_text, ''))
  ),
  fts_ranked AS (
    SELECT
      f.id,
      f.fts_val,
      ROW_NUMBER() OVER (ORDER BY f.fts_val DESC, f.id ASC)::integer AS r_fts
    FROM fts_raw f
    LIMIT 40
  ),
  combined AS (
    SELECT
      coalesce(v.id, f.id) AS doc_id,
      coalesce(v.cos_val, 0.0) AS cos_val,
      coalesce(f.fts_val, 0.0) AS fts_val,
      v.r_vec,
      f.r_fts,
      (
        CASE WHEN v.r_vec IS NOT NULL THEN 1.0 / (v_k + v.r_vec)::double precision ELSE 0.0 END +
        CASE WHEN f.r_fts IS NOT NULL THEN 1.0 / (v_k + f.r_fts)::double precision ELSE 0.0 END
      ) AS rrf_val
    FROM vec_ranked v
    FULL OUTER JOIN fts_ranked f ON v.id = f.id
  )
  SELECT
    p.id,
    p.policy_code,
    p.title,
    p.content,
    p.category,
    p.policy_window_days,
    p.auto_limit_cents,
    round(c.cos_val::numeric, 6)::double precision AS cosine_score,
    round(c.fts_val::numeric, 6)::double precision AS fts_rank,
    c.r_vec AS vector_pos,
    c.r_fts AS fts_pos,
    round(c.rrf_val::numeric, 6)::double precision AS rrf_score,
    p.is_seeded
  FROM combined c
  JOIN public.graphops_policy_chunks p ON p.id = c.doc_id
  WHERE p.workspace_id = p_workspace_id
  ORDER BY c.rrf_val DESC, c.cos_val DESC, p.policy_code ASC
  LIMIT v_limit;
END;
$$;

-- RPC 3: Scoped policy upsert
CREATE OR REPLACE FUNCTION public.graphops_upsert_policy(
  p_workspace_id text,
  p_id text,
  p_policy_code text,
  p_title text,
  p_content text,
  p_category text,
  p_policy_window_days integer,
  p_auto_limit_cents integer,
  p_embedding extensions.vector(384),
  p_is_seeded boolean DEFAULT false
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_policy_chunks (
    id, workspace_id, policy_code, title, content, category,
    policy_window_days, auto_limit_cents, embedding, is_seeded
  )
  VALUES (
    p_id, p_workspace_id, p_policy_code, p_title, p_content, p_category,
    p_policy_window_days, p_auto_limit_cents, p_embedding, p_is_seeded
  )
  ON CONFLICT (workspace_id, policy_code) DO UPDATE SET
    title = EXCLUDED.title,
    content = EXCLUDED.content,
    category = EXCLUDED.category,
    policy_window_days = EXCLUDED.policy_window_days,
    auto_limit_cents = EXCLUDED.auto_limit_cents,
    embedding = EXCLUDED.embedding;
END;
$$;

-- RPC 4: List policies in workspace (excluding raw embedding array)
CREATE OR REPLACE FUNCTION public.graphops_list_policies(p_workspace_id text)
RETURNS TABLE (
  id text,
  policy_code text,
  title text,
  content text,
  category text,
  policy_window_days integer,
  auto_limit_cents integer,
  is_seeded boolean,
  created_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    p.id, p.policy_code, p.title, p.content, p.category,
    p.policy_window_days, p.auto_limit_cents, p.is_seeded, p.created_at
  FROM public.graphops_policy_chunks p
  WHERE p.workspace_id = p_workspace_id
  ORDER BY p.policy_code ASC;
END;
$$;

-- RPC 5: Delete non-seeded policy
CREATE OR REPLACE FUNCTION public.graphops_delete_policy(p_workspace_id text, p_policy_code text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_deleted integer;
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  DELETE FROM public.graphops_policy_chunks
  WHERE workspace_id = p_workspace_id
    AND policy_code = p_policy_code
    AND is_seeded = false;
  GET DIAGNOSTICS v_deleted = ROW_COUNT;
  RETURN v_deleted > 0;
END;
$$;

-- RPC 6: Order upsert and queries
CREATE OR REPLACE FUNCTION public.graphops_upsert_order(
  p_workspace_id text,
  p_order_id text,
  p_customer_name text,
  p_customer_tier text,
  p_total_cents integer,
  p_delivered_days_ago integer,
  p_status text,
  p_prior_refunds_90d integer,
  p_sku_summary text,
  p_region text,
  p_is_seeded boolean DEFAULT false
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_orders (
    workspace_id, order_id, customer_name, customer_tier, total_cents,
    delivered_days_ago, status, prior_refunds_90d, sku_summary, region, is_seeded
  )
  VALUES (
    p_workspace_id, p_order_id, p_customer_name, p_customer_tier, p_total_cents,
    p_delivered_days_ago, p_status, p_prior_refunds_90d, p_sku_summary, p_region, p_is_seeded
  )
  ON CONFLICT (workspace_id, order_id) DO UPDATE SET
    customer_name = EXCLUDED.customer_name,
    customer_tier = EXCLUDED.customer_tier,
    total_cents = EXCLUDED.total_cents,
    delivered_days_ago = EXCLUDED.delivered_days_ago,
    status = EXCLUDED.status,
    prior_refunds_90d = EXCLUDED.prior_refunds_90d,
    sku_summary = EXCLUDED.sku_summary,
    region = EXCLUDED.region;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_list_orders(p_workspace_id text)
RETURNS TABLE (
  order_id text,
  customer_name text,
  customer_tier text,
  total_cents integer,
  delivered_days_ago integer,
  status text,
  prior_refunds_90d integer,
  sku_summary text,
  region text,
  is_seeded boolean,
  created_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    o.order_id, o.customer_name, o.customer_tier, o.total_cents,
    o.delivered_days_ago, o.status, o.prior_refunds_90d, o.sku_summary,
    o.region, o.is_seeded, o.created_at
  FROM public.graphops_orders o
  WHERE o.workspace_id = p_workspace_id
  ORDER BY o.order_id ASC;
END;
$$;

-- RPC 7: Thread metadata persistence
CREATE OR REPLACE FUNCTION public.graphops_upsert_thread(
  p_workspace_id text,
  p_thread_id text,
  p_title text,
  p_scenario_key text,
  p_status text,
  p_outcome text,
  p_current_node text,
  p_step_count integer,
  p_parent_thread_id text,
  p_parent_checkpoint_id text,
  p_fork_from_node text,
  p_initial_message text,
  p_order_id text,
  p_execution_mode text,
  p_final_response text
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_threads (
    thread_id, workspace_id, title, scenario_key, status, outcome, current_node,
    step_count, parent_thread_id, parent_checkpoint_id, fork_from_node,
    initial_message, order_id, execution_mode, final_response, created_at, updated_at
  )
  VALUES (
    p_thread_id, p_workspace_id, p_title, p_scenario_key, p_status, p_outcome, p_current_node,
    p_step_count, p_parent_thread_id, p_parent_checkpoint_id, p_fork_from_node,
    p_initial_message, p_order_id, p_execution_mode, p_final_response, now(), now()
  )
  ON CONFLICT (thread_id) DO UPDATE SET
    title = EXCLUDED.title,
    status = EXCLUDED.status,
    outcome = EXCLUDED.outcome,
    current_node = EXCLUDED.current_node,
    step_count = EXCLUDED.step_count,
    execution_mode = EXCLUDED.execution_mode,
    final_response = EXCLUDED.final_response,
    updated_at = now()
  WHERE public.graphops_threads.workspace_id = p_workspace_id;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_list_threads(p_workspace_id text, p_limit integer DEFAULT 50)
RETURNS TABLE (
  thread_id text,
  title text,
  scenario_key text,
  status text,
  outcome text,
  current_node text,
  step_count integer,
  parent_thread_id text,
  parent_checkpoint_id text,
  fork_from_node text,
  initial_message text,
  order_id text,
  execution_mode text,
  final_response text,
  created_at timestamptz,
  updated_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    t.thread_id, t.title, t.scenario_key, t.status, t.outcome, t.current_node,
    t.step_count, t.parent_thread_id, t.parent_checkpoint_id, t.fork_from_node,
    t.initial_message, t.order_id, t.execution_mode, t.final_response,
    t.created_at, t.updated_at
  FROM public.graphops_threads t
  WHERE t.workspace_id = p_workspace_id
  ORDER BY t.updated_at DESC
  LIMIT LEAST(GREATEST(p_limit, 1), 200);
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_get_thread(p_workspace_id text, p_thread_id text)
RETURNS TABLE (
  thread_id text,
  title text,
  scenario_key text,
  status text,
  outcome text,
  current_node text,
  step_count integer,
  parent_thread_id text,
  parent_checkpoint_id text,
  fork_from_node text,
  initial_message text,
  order_id text,
  execution_mode text,
  final_response text,
  created_at timestamptz,
  updated_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    t.thread_id, t.title, t.scenario_key, t.status, t.outcome, t.current_node,
    t.step_count, t.parent_thread_id, t.parent_checkpoint_id, t.fork_from_node,
    t.initial_message, t.order_id, t.execution_mode, t.final_response,
    t.created_at, t.updated_at
  FROM public.graphops_threads t
  WHERE t.workspace_id = p_workspace_id AND t.thread_id = p_thread_id
  LIMIT 1;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_delete_thread(p_workspace_id text, p_thread_id text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_deleted integer;
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  DELETE FROM public.graphops_writes WHERE workspace_id = p_workspace_id AND thread_id = p_thread_id;
  DELETE FROM public.graphops_checkpoints WHERE workspace_id = p_workspace_id AND thread_id = p_thread_id;
  DELETE FROM public.graphops_threads WHERE workspace_id = p_workspace_id AND thread_id = p_thread_id;
  GET DIAGNOSTICS v_deleted = ROW_COUNT;
  RETURN v_deleted > 0;
END;
$$;

-- RPC 8: LangGraph checkpoint storage & reads
CREATE OR REPLACE FUNCTION public.graphops_put_checkpoint(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text,
  p_checkpoint_id text,
  p_parent_checkpoint_id text,
  p_node_name text,
  p_step_index integer,
  p_checkpoint_type text,
  p_checkpoint_b64 text,
  p_metadata_type text,
  p_metadata_b64 text,
  p_state_json jsonb,
  p_pending_interrupt jsonb DEFAULT NULL,
  p_duration_ms integer DEFAULT 0
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_checkpoints (
    workspace_id, thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
    node_name, step_index, checkpoint_type, checkpoint_b64, metadata_type, metadata_b64,
    state_json, pending_interrupt, duration_ms, created_at
  )
  VALUES (
    p_workspace_id, p_thread_id, coalesce(p_checkpoint_ns, ''), p_checkpoint_id,
    p_parent_checkpoint_id, p_node_name, p_step_index, p_checkpoint_type, p_checkpoint_b64,
    p_metadata_type, p_metadata_b64, coalesce(p_state_json, '{}'::jsonb),
    p_pending_interrupt, coalesce(p_duration_ms, 0), now()
  )
  ON CONFLICT (workspace_id, thread_id, checkpoint_ns, checkpoint_id) DO UPDATE SET
    node_name = EXCLUDED.node_name,
    step_index = EXCLUDED.step_index,
    checkpoint_type = EXCLUDED.checkpoint_type,
    checkpoint_b64 = EXCLUDED.checkpoint_b64,
    metadata_type = EXCLUDED.metadata_type,
    metadata_b64 = EXCLUDED.metadata_b64,
    state_json = EXCLUDED.state_json,
    pending_interrupt = EXCLUDED.pending_interrupt,
    duration_ms = EXCLUDED.duration_ms;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_list_checkpoints(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text DEFAULT '',
  p_limit integer DEFAULT 100
)
RETURNS TABLE (
  checkpoint_id text,
  parent_checkpoint_id text,
  checkpoint_ns text,
  node_name text,
  step_index integer,
  checkpoint_type text,
  checkpoint_b64 text,
  metadata_type text,
  metadata_b64 text,
  state_json jsonb,
  pending_interrupt jsonb,
  duration_ms integer,
  created_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    c.checkpoint_id, c.parent_checkpoint_id, c.checkpoint_ns, c.node_name,
    c.step_index, c.checkpoint_type, c.checkpoint_b64, c.metadata_type,
    c.metadata_b64, c.state_json, c.pending_interrupt, c.duration_ms, c.created_at
  FROM public.graphops_checkpoints c
  WHERE c.workspace_id = p_workspace_id
    AND c.thread_id = p_thread_id
    AND c.checkpoint_ns = coalesce(p_checkpoint_ns, '')
  ORDER BY c.step_index ASC, c.created_at ASC, c.checkpoint_id ASC
  LIMIT LEAST(GREATEST(p_limit, 1), 200);
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_put_write(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text,
  p_checkpoint_id text,
  p_task_id text,
  p_idx integer,
  p_channel text,
  p_value_type text,
  p_value_b64 text,
  p_task_path text DEFAULT ''
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_writes (
    workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id, idx,
    channel, value_type, value_b64, task_path, created_at
  )
  VALUES (
    p_workspace_id, p_thread_id, coalesce(p_checkpoint_ns, ''), p_checkpoint_id,
    p_task_id, p_idx, p_channel, p_value_type, p_value_b64, coalesce(p_task_path, ''), now()
  )
  ON CONFLICT (workspace_id, thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO UPDATE SET
    channel = EXCLUDED.channel,
    value_type = EXCLUDED.value_type,
    value_b64 = EXCLUDED.value_b64,
    task_path = EXCLUDED.task_path;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_list_writes(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text,
  p_checkpoint_id text
)
RETURNS TABLE (
  task_id text,
  idx integer,
  channel text,
  value_type text,
  value_b64 text,
  task_path text
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT w.task_id, w.idx, w.channel, w.value_type, w.value_b64, w.task_path
  FROM public.graphops_writes w
  WHERE w.workspace_id = p_workspace_id
    AND w.thread_id = p_thread_id
    AND w.checkpoint_ns = coalesce(p_checkpoint_ns, '')
    AND w.checkpoint_id = p_checkpoint_id
  ORDER BY w.task_id ASC, w.idx ASC;
END;
$$;

-- RPC 9: Atomic rate-limit bucket check and increment
CREATE OR REPLACE FUNCTION public.graphops_consume_rate_limit(
  p_bucket_key text,
  p_window_seconds integer,
  p_max_requests integer
)
RETURNS TABLE (allowed boolean, remaining integer, reset_in_seconds integer)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_now timestamptz := now();
  v_row public.graphops_rate_limits%ROWTYPE;
BEGIN
  PERFORM set_config('app.rate_bucket', p_bucket_key, true);

  SELECT * INTO v_row
  FROM public.graphops_rate_limits
  WHERE bucket_key = p_bucket_key
  FOR UPDATE;

  IF NOT FOUND OR v_row.window_reset_at <= v_now THEN
    INSERT INTO public.graphops_rate_limits (bucket_key, request_count, window_reset_at, updated_at)
    VALUES (p_bucket_key, 1, v_now + make_interval(secs => GREATEST(p_window_seconds, 1)), v_now)
    ON CONFLICT (bucket_key) DO UPDATE SET
      request_count = 1,
      window_reset_at = v_now + make_interval(secs => GREATEST(p_window_seconds, 1)),
      updated_at = v_now;
    RETURN QUERY SELECT true, GREATEST(p_max_requests - 1, 0), GREATEST(p_window_seconds, 1);
    RETURN;
  END IF;

  IF v_row.request_count >= p_max_requests THEN
    RETURN QUERY SELECT false, 0, GREATEST(CEIL(EXTRACT(EPOCH FROM (v_row.window_reset_at - v_now)))::integer, 1);
    RETURN;
  END IF;

  UPDATE public.graphops_rate_limits
  SET request_count = request_count + 1,
      updated_at = v_now
  WHERE bucket_key = p_bucket_key;

  RETURN QUERY SELECT
    true,
    GREATEST(p_max_requests - (v_row.request_count + 1), 0),
    GREATEST(CEIL(EXTRACT(EPOCH FROM (v_row.window_reset_at - v_now)))::integer, 1);
END;
$$;

GRANT EXECUTE ON FUNCTION public.graphops_ensure_workspace(text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_hybrid_policy_search(text, text, extensions.vector, integer, integer) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_upsert_policy(text, text, text, text, text, text, integer, integer, extensions.vector, boolean) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_policies(text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_delete_policy(text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_upsert_order(text, text, text, text, integer, integer, text, integer, text, text, boolean) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_orders(text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_upsert_thread(text, text, text, text, text, text, text, integer, text, text, text, text, text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_threads(text, integer) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_get_thread(text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_delete_thread(text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_put_checkpoint(text, text, text, text, text, text, integer, text, text, text, text, jsonb, jsonb, integer) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_checkpoints(text, text, text, integer) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_put_write(text, text, text, text, text, integer, text, text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_writes(text, text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_consume_rate_limit(text, integer, integer) TO anon, authenticated;

-- ============================================================================
-- v2.0 Additive Schema Extensions (CAS locking, idempotency, webhooks, blobs)
-- ============================================================================

-- Track head checkpoint ID on threads for atomic compare-and-swap resume locking
ALTER TABLE public.graphops_threads
  ADD COLUMN IF NOT EXISTS current_checkpoint_id text;

-- Keep current_checkpoint_id synchronized whenever a checkpoint is written
CREATE OR REPLACE FUNCTION public.graphops_put_checkpoint(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text,
  p_checkpoint_id text,
  p_parent_checkpoint_id text,
  p_node_name text,
  p_step_index integer,
  p_checkpoint_type text,
  p_checkpoint_b64 text,
  p_metadata_type text,
  p_metadata_b64 text,
  p_state_json jsonb,
  p_pending_interrupt jsonb DEFAULT NULL,
  p_duration_ms integer DEFAULT 0
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_checkpoints (
    workspace_id, thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
    node_name, step_index, checkpoint_type, checkpoint_b64, metadata_type, metadata_b64,
    state_json, pending_interrupt, duration_ms, created_at
  )
  VALUES (
    p_workspace_id, p_thread_id, coalesce(p_checkpoint_ns, ''), p_checkpoint_id,
    p_parent_checkpoint_id, p_node_name, p_step_index, p_checkpoint_type, p_checkpoint_b64,
    p_metadata_type, p_metadata_b64, coalesce(p_state_json, '{}'::jsonb),
    p_pending_interrupt, coalesce(p_duration_ms, 0), now()
  )
  ON CONFLICT (workspace_id, thread_id, checkpoint_ns, checkpoint_id) DO UPDATE SET
    node_name = EXCLUDED.node_name,
    step_index = EXCLUDED.step_index,
    checkpoint_type = EXCLUDED.checkpoint_type,
    checkpoint_b64 = EXCLUDED.checkpoint_b64,
    metadata_type = EXCLUDED.metadata_type,
    metadata_b64 = EXCLUDED.metadata_b64,
    state_json = EXCLUDED.state_json,
    pending_interrupt = EXCLUDED.pending_interrupt,
    duration_ms = EXCLUDED.duration_ms;

  IF coalesce(p_checkpoint_ns, '') = '' THEN
    UPDATE public.graphops_threads
    SET current_checkpoint_id = p_checkpoint_id,
        updated_at = now()
    WHERE workspace_id = p_workspace_id AND thread_id = p_thread_id;
  END IF;
END;
$$;

-- 8. Idempotency key registry for mutating resume/compensate endpoints
CREATE TABLE IF NOT EXISTS public.graphops_idempotency (
  workspace_id text NOT NULL,
  scope text NOT NULL,
  idempotency_key text NOT NULL,
  request_hash text NOT NULL,
  status_code integer NOT NULL DEFAULT 200,
  response_json jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, scope, idempotency_key)
);

-- 9. Outbound webhook delivery log with redacted target URLs
CREATE TABLE IF NOT EXISTS public.graphops_webhook_deliveries (
  delivery_id text PRIMARY KEY,
  workspace_id text NOT NULL,
  thread_id text NOT NULL,
  event_type text NOT NULL,
  target_url_redacted text NOT NULL,
  payload_json jsonb NOT NULL DEFAULT '{}'::jsonb,
  status text NOT NULL CHECK (status IN ('pending', 'delivered', 'failed')),
  attempts integer NOT NULL DEFAULT 1 CHECK (attempts >= 0),
  http_status integer,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_graphops_webhook_deliv_thread
  ON public.graphops_webhook_deliveries (workspace_id, thread_id, created_at DESC);

-- 10. Immutable deduplicated state blobs for checkpoint compaction
CREATE TABLE IF NOT EXISTS public.graphops_state_blobs (
  workspace_id text NOT NULL,
  blob_hash text NOT NULL,
  payload_json jsonb NOT NULL,
  byte_size integer NOT NULL DEFAULT 0 CHECK (byte_size >= 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, blob_hash)
);

ALTER TABLE public.graphops_idempotency ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_webhook_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.graphops_state_blobs ENABLE ROW LEVEL SECURITY;

GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_idempotency TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_webhook_deliveries TO anon, authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.graphops_state_blobs TO anon, authenticated;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'graphops_idempotency' AND policyname = 'graphops_idempotency_all'
  ) THEN
    CREATE POLICY graphops_idempotency_all ON public.graphops_idempotency
      FOR ALL TO anon, authenticated
      USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
      WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'graphops_webhook_deliveries' AND policyname = 'graphops_webhook_deliveries_all'
  ) THEN
    CREATE POLICY graphops_webhook_deliveries_all ON public.graphops_webhook_deliveries
      FOR ALL TO anon, authenticated
      USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
      WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'graphops_state_blobs' AND policyname = 'graphops_state_blobs_all'
  ) THEN
    CREATE POLICY graphops_state_blobs_all ON public.graphops_state_blobs
      FOR ALL TO anon, authenticated
      USING (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')))
      WITH CHECK (workspace_id = (SELECT NULLIF(current_setting('app.workspace_id', true), '')));
  END IF;
END $$;

-- RPC 10: Atomic compare-and-swap claim before invoking Command(resume=...)
CREATE OR REPLACE FUNCTION public.graphops_claim_thread_for_resume(
  p_workspace_id text,
  p_thread_id text,
  p_expected_checkpoint_id text DEFAULT NULL
)
RETURNS TABLE (claimed boolean, conflict_reason text)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_updated integer;
  v_status text;
  v_head text;
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);

  UPDATE public.graphops_threads
  SET status = 'running',
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND thread_id = p_thread_id
    AND status = 'interrupted'
    AND (
      p_expected_checkpoint_id IS NULL
      OR current_checkpoint_id IS NULL
      OR current_checkpoint_id = p_expected_checkpoint_id
    );
  GET DIAGNOSTICS v_updated = ROW_COUNT;
  IF v_updated = 1 THEN
    RETURN QUERY SELECT true, NULL::text;
    RETURN;
  END IF;

  SELECT t.status, t.current_checkpoint_id INTO v_status, v_head
  FROM public.graphops_threads t
  WHERE t.workspace_id = p_workspace_id AND t.thread_id = p_thread_id
  LIMIT 1;

  IF NOT FOUND THEN
    RETURN QUERY SELECT false, 'Thread not found.'::text;
    RETURN;
  END IF;
  IF v_status <> 'interrupted' THEN
    RETURN QUERY SELECT false, format('Thread is in status ''%s'' and cannot be resumed.', v_status);
    RETURN;
  END IF;
  RETURN QUERY SELECT false, format('Checkpoint mismatch: head is ''%s''.', coalesce(v_head, 'unknown'));
END;
$$;

-- RPC 11: Delete a single checkpoint row during compaction
CREATE OR REPLACE FUNCTION public.graphops_delete_checkpoint(
  p_workspace_id text,
  p_thread_id text,
  p_checkpoint_ns text,
  p_checkpoint_id text
)
RETURNS boolean
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_deleted integer;
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  DELETE FROM public.graphops_checkpoints
  WHERE workspace_id = p_workspace_id
    AND thread_id = p_thread_id
    AND checkpoint_ns = coalesce(p_checkpoint_ns, '')
    AND checkpoint_id = p_checkpoint_id;
  GET DIAGNOSTICS v_deleted = ROW_COUNT;
  RETURN v_deleted > 0;
END;
$$;

-- RPC 12: Idempotency record read/write
CREATE OR REPLACE FUNCTION public.graphops_get_idempotency(
  p_workspace_id text,
  p_scope text,
  p_idempotency_key text
)
RETURNS TABLE (request_hash text, status_code integer, response_json jsonb, created_at timestamptz)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT i.request_hash, i.status_code, i.response_json, i.created_at
  FROM public.graphops_idempotency i
  WHERE i.workspace_id = p_workspace_id
    AND i.scope = p_scope
    AND i.idempotency_key = p_idempotency_key
  LIMIT 1;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_save_idempotency(
  p_workspace_id text,
  p_scope text,
  p_idempotency_key text,
  p_request_hash text,
  p_status_code integer,
  p_response_json jsonb
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_idempotency (
    workspace_id, scope, idempotency_key, request_hash, status_code, response_json, created_at
  )
  VALUES (
    p_workspace_id, p_scope, p_idempotency_key, p_request_hash, p_status_code,
    coalesce(p_response_json, '{}'::jsonb), now()
  )
  ON CONFLICT (workspace_id, scope, idempotency_key) DO NOTHING;
END;
$$;

-- RPC 13: Webhook delivery log CRUD
CREATE OR REPLACE FUNCTION public.graphops_record_webhook_delivery(
  p_delivery_id text,
  p_workspace_id text,
  p_thread_id text,
  p_event_type text,
  p_target_url_redacted text,
  p_payload_json jsonb,
  p_status text,
  p_attempts integer,
  p_http_status integer DEFAULT NULL,
  p_last_error text DEFAULT NULL
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_webhook_deliveries (
    delivery_id, workspace_id, thread_id, event_type, target_url_redacted,
    payload_json, status, attempts, http_status, last_error, created_at, updated_at
  )
  VALUES (
    p_delivery_id, p_workspace_id, p_thread_id, p_event_type, p_target_url_redacted,
    coalesce(p_payload_json, '{}'::jsonb), p_status, greatest(p_attempts, 1),
    p_http_status, p_last_error, now(), now()
  )
  ON CONFLICT (delivery_id) DO UPDATE SET
    status = EXCLUDED.status,
    attempts = EXCLUDED.attempts,
    http_status = EXCLUDED.http_status,
    last_error = EXCLUDED.last_error,
    updated_at = now()
  WHERE public.graphops_webhook_deliveries.workspace_id = p_workspace_id;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_list_webhook_deliveries(
  p_workspace_id text,
  p_thread_id text
)
RETURNS TABLE (
  delivery_id text,
  thread_id text,
  event_type text,
  target_url_redacted text,
  payload_json jsonb,
  status text,
  attempts integer,
  http_status integer,
  last_error text,
  created_at timestamptz,
  updated_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    d.delivery_id, d.thread_id, d.event_type, d.target_url_redacted, d.payload_json,
    d.status, d.attempts, d.http_status, d.last_error, d.created_at, d.updated_at
  FROM public.graphops_webhook_deliveries d
  WHERE d.workspace_id = p_workspace_id AND d.thread_id = p_thread_id
  ORDER BY d.created_at DESC;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_get_webhook_delivery(
  p_workspace_id text,
  p_delivery_id text
)
RETURNS TABLE (
  delivery_id text,
  thread_id text,
  event_type text,
  target_url_redacted text,
  payload_json jsonb,
  status text,
  attempts integer,
  http_status integer,
  last_error text,
  created_at timestamptz,
  updated_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT
    d.delivery_id, d.thread_id, d.event_type, d.target_url_redacted, d.payload_json,
    d.status, d.attempts, d.http_status, d.last_error, d.created_at, d.updated_at
  FROM public.graphops_webhook_deliveries d
  WHERE d.workspace_id = p_workspace_id AND d.delivery_id = p_delivery_id
  LIMIT 1;
END;
$$;

-- RPC 14: State blob deduplication storage
CREATE OR REPLACE FUNCTION public.graphops_put_state_blob(
  p_workspace_id text,
  p_blob_hash text,
  p_payload_json jsonb,
  p_byte_size integer
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  INSERT INTO public.graphops_state_blobs (workspace_id, blob_hash, payload_json, byte_size, created_at)
  VALUES (p_workspace_id, p_blob_hash, p_payload_json, greatest(p_byte_size, 0), now())
  ON CONFLICT (workspace_id, blob_hash) DO NOTHING;
END;
$$;

CREATE OR REPLACE FUNCTION public.graphops_get_state_blob(
  p_workspace_id text,
  p_blob_hash text
)
RETURNS TABLE (payload_json jsonb)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', p_workspace_id, true);
  RETURN QUERY
  SELECT b.payload_json
  FROM public.graphops_state_blobs b
  WHERE b.workspace_id = p_workspace_id AND b.blob_hash = p_blob_hash
  LIMIT 1;
END;
$$;

GRANT EXECUTE ON FUNCTION public.graphops_claim_thread_for_resume(text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_delete_checkpoint(text, text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_get_idempotency(text, text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_save_idempotency(text, text, text, text, integer, jsonb) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_record_webhook_delivery(text, text, text, text, text, jsonb, text, integer, integer, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_list_webhook_deliveries(text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_get_webhook_delivery(text, text) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_put_state_blob(text, text, jsonb, integer) TO anon, authenticated;
GRANT EXECUTE ON FUNCTION public.graphops_get_state_blob(text, text) TO anon, authenticated;
