//! The BigQuery **REST transport** — `jobs.insert` + poll, in process.

use crate::load::{JobLeft, no_attempt_made, truncate};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::error::codes;
use crate::secret::Secret;
use anyhow::{Context, OrCode as _, Result};
use serde_json::{Value, json};

use crate::config::DestinationCredential;
use crate::error::retry::MAX_TRANSIENT_RETRIES;
use crate::error::retry::{is_transient_status, should_back_off, wait_before};
use crate::gcp_auth::{self, BlockingAdcTokenSource};

/// BigQuery's JSON API root.
const DEFAULT_ENDPOINT: &str = "https://bigquery.googleapis.com";

/// Per-request ceiling.
#[cfg(not(test))]
const HTTP_TIMEOUT: Duration = Duration::from_secs(120);
/// One second in the unit tests, where a request is watched reaching the ceiling.
#[cfg(test)]
const HTTP_TIMEOUT: Duration = Duration::from_secs(1);

/// How long the poll loop waits for ONE job before giving up on it.
const JOB_POLL_DEADLINE: Duration = Duration::from_hours(4);

/// How long a load waits to see a job it cancelled end.
#[cfg(not(test))]
const CANCEL_GRACE: Duration = Duration::from_mins(2);
/// None in the unit tests, where the stand answers at once.
#[cfg(test)]
const CANCEL_GRACE: Duration = Duration::ZERO;

/// A blocking BigQuery JSON-API client scoped to one project.
pub struct BigQueryApi {
    project: String,
    /// `jobReference.location` for inserted jobs.
    location: Option<String>,
    /// The dataset the jobs write, whose location a job inserted without an answer is fetched in (`jobs.get` 404s without one outside the US/EU multi-regions).
    dataset: Option<String>,
    /// That dataset's location, read once from `datasets.get` when first needed.
    dataset_location: std::sync::OnceLock<Option<String>>,
    endpoint: String,
    http: reqwest::blocking::Client,
    auth: Auth,
    /// Where every finished job is recorded, with what BigQuery reported of it.
    journal: crate::load::result::JobJournal,
}

impl std::fmt::Debug for BigQueryApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQueryApi")
            .field("project", &self.project)
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

/// Where a bearer token comes from, resolved once at client construction.
enum Auth {
    /// An operator-supplied token (`RIVET_BQ_ACCESS_TOKEN`).
    Static(Secret),
    /// ADC credentials — `authorized_user` (refresh_token grant) or a `service_account` key file (RS256 jwt-bearer grant), both minted in process through the shared `gcp_auth` seam.
    Adc(std::sync::Arc<BlockingAdcTokenSource>),
    /// Documented fallback for the credential shapes rivet has no in-process minting path for.
    GcloudCli,
}

/// The one BigQuery HTTP client of this process: every table's API holds a clone of it.
fn shared_http() -> Result<reqwest::blocking::Client> {
    static HTTP: std::sync::OnceLock<reqwest::blocking::Client> = std::sync::OnceLock::new();
    if let Some(http) = HTTP.get() {
        return Ok(http.clone());
    }
    let built = crate::http::blocking_client(Vec::new())
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)?
        .timeout(HTTP_TIMEOUT)
        .build()
        .or_code(&codes::INTERNAL_LOAD_INVARIANT)
        .context("building the BigQuery HTTP client")?;
    Ok(HTTP.get_or_init(|| built).clone())
}

/// The API endpoint: `override_` when set and not empty, else Google's.
fn api_endpoint(override_: Option<String>) -> Result<String> {
    let Some(endpoint) = override_.filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_ENDPOINT.to_string());
    };
    crate::config::url::require_https_bigquery_endpoint(&endpoint)?;
    Ok(endpoint)
}

impl BigQueryApi {
    /// Build a client for `project`, resolving the token source eagerly so a missing credential is reported before the first job is enqueued.
    pub(crate) fn new(project: &str, credential: &DestinationCredential) -> Result<Self> {
        let http = shared_http()?;
        Ok(Self {
            project: project.to_string(),
            location: crate::host_env::EnvVar::BqLocation
                .var()
                .ok()
                .filter(|s| !s.is_empty()),
            dataset: None,
            dataset_location: std::sync::OnceLock::new(),
            endpoint: api_endpoint(crate::host_env::EnvVar::BqApiEndpoint.var().ok())?,
            auth: Auth::resolve(&http, credential)?,
            http,
            journal: Default::default(),
        })
    }

    /// Record every job this client finishes in `journal`.
    pub(crate) fn journaled(mut self, journal: crate::load::result::JobJournal) -> Self {
        self.journal = journal;
        self
    }

    /// A client whose jobs write `dataset`, so a job it has to fetch by id is polled in that dataset's location.
    pub fn for_dataset(
        project: &str,
        dataset: &str,
        credential: &DestinationCredential,
    ) -> Result<Self> {
        let mut api = Self::new(project, credential)?;
        api.dataset = Some(dataset.to_string());
        Ok(api)
    }

    /// The location a job inserted without an answer is fetched in.
    fn fetch_location(&self) -> Option<String> {
        if self.location.is_some() {
            return self.location.clone();
        }
        let dataset = self.dataset.as_deref()?;
        self.dataset_location
            .get_or_init(|| match self.read_dataset_location(dataset) {
                Ok(loc) => loc,
                Err(e) => {
                    log::warn!(
                        target: "rivet::load::bq_rest", "BigQuery datasets.get for {dataset} failed ({e:#}); polling without a \
                         location"
                    );
                    None
                }
            })
            .clone()
    }

    /// What `datasets.get` says of `dataset`: its resource, no such dataset, or `accessDenied` for this credential.
    pub fn dataset_state(&self, dataset: &str) -> Result<Dataset> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/datasets/{dataset}",
            self.endpoint, self.project
        );
        let resp = self.get_response(&url, "datasets.get")?;
        match resp.status().as_u16() {
            404 => Ok(Dataset::Missing),
            403 => {
                let body = resp.text().unwrap_or_default();
                match api_error_reasons(&body).iter().any(|r| r == "accessDenied") {
                    true => Ok(seeded!(
                        "check-reads-denied-as-missing",
                        Dataset::Missing,
                        Dataset::Denied(api_error_detail(403, &body))
                    )),
                    false => Err(api_refusal(403, &body, "datasets.get")),
                }
            }
            _ => Self::read_json(resp, "datasets.get").map(Dataset::Found),
        }
    }

    /// `location` of `dataset` from `datasets.get`.
    fn read_dataset_location(&self, dataset: &str) -> Result<Option<String>> {
        match self.dataset_state(dataset)? {
            Dataset::Found(resource) => Ok(parse_dataset_location(&resource)),
            Dataset::Missing => Ok(None),
            Dataset::Denied(detail) => Err(crate::load::warehouse_http_error(
                403,
                format!("BigQuery datasets.get failed: {detail}"),
            )),
        }
    }

    /// Run a query job to completion, tagged with `labels`.
    pub(crate) fn run_query(&self, sql: &str, labels: &BTreeMap<String, String>) -> Result<String> {
        let job_ref = self.settle(self.insert_query_job(sql, labels)?)?;
        Ok(job_ref.job_id)
    }

    /// Run a query job and read the first cell of its first row as a `u64` — the `COUNT(*)` shape.
    pub(crate) fn run_query_scalar(
        &self,
        sql: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<u64> {
        let job_ref = self.settle(self.insert_query_job(sql, labels)?)?;
        let results = self.get_json(&self.query_results_url(&job_ref), "getQueryResults")?;
        parse_scalar_u64(&results)
    }

    /// Run a query job and read its first row as strings (`NULL` → `None`).
    pub(crate) fn run_query_first_row(
        &self,
        sql: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<Vec<Option<String>>> {
        let job_ref = self.settle(self.insert_query_job(sql, labels)?)?;
        let results = self.get_json(&self.query_results_url(&job_ref), "getQueryResults")?;
        parse_first_row(&results)
    }

    /// The `tables.get` resource of `dataset.table` when it is a table: metadata, no query job.
    pub fn table_metadata(&self, dataset: &str, table: &str) -> Result<Option<Value>> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/datasets/{dataset}/tables/{table}",
            self.endpoint, self.project
        );
        Ok(self.get_json_if_found(&url, "tables.get")?.filter(is_table))
    }

    /// What `dataset.table` names, from `tables.get`: metadata, no query job.
    pub(crate) fn object_kind(
        &self,
        dataset: &str,
        table: &str,
    ) -> Result<crate::load::ObjectKind> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/datasets/{dataset}/tables/{table}",
            self.endpoint, self.project
        );
        kind_of_resource(self.get_json_if_found(&url, "tables.get")?.as_ref())
    }

    /// The row access policies of this project's tables.
    pub(crate) fn row_policies(&self) -> RowPolicyReader<'_> {
        RowPolicyReader { api: self }
    }

    /// `tables.patch` on `dataset.table` with `body`.
    pub(crate) fn patch_table(&self, dataset: &str, table: &str, body: &Value) -> Result<Value> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/datasets/{dataset}/tables/{table}",
            self.endpoint, self.project
        );
        let resp = self
            .authorized(self.http.patch(&url))?
            .json(body)
            .send()
            .map_err(|e| {
                crate::unreachable::describe_http_error(
                    &self.endpoint,
                    crate::error::Surface::BigQueryApi,
                    e,
                )
            })
            .context("BigQuery tables.patch request failed")?;
        Self::read_json(resp, "tables.patch")
    }

    /// `numRows` of `dataset.table` from `tables.get`.
    pub(crate) fn table_num_rows(&self, dataset: &str, table: &str) -> Result<Option<u64>> {
        let Some(meta) = self.table_metadata(dataset, table)? else {
            return Ok(None);
        };
        let rows = meta.get("numRows").and_then(Value::as_str).ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery tables.get returned no numRows",
            )
        })?;
        rows.parse::<u64>()
            .map(Some)
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("BigQuery returned a non-numeric numRows: {rows}"))
    }

    /// Take an inserted job to a terminal state.
    fn settle(&self, job: Value) -> Result<JobRef> {
        let job_ref = parse_job_reference(&job, &self.project)?;
        let terminal = match job_outcome(&job) {
            JobOutcome::Running => self.await_terminal(&job_ref, JOB_POLL_DEADLINE)?,
            JobOutcome::Done | JobOutcome::Failed(_) => job,
        };
        let mut record = warehouse_job(&job_ref.job_id, &terminal);
        if record.dml.is_none() && is_script(&terminal) {
            record.dml = self.child_dml(&job_ref);
        }
        self.journal.record(record);
        match job_outcome(&terminal) {
            JobOutcome::Failed(detail) => Err(job_failed(&job_ref.job_id, &detail, &terminal)),
            JobOutcome::Done | JobOutcome::Running => Ok(job_ref),
        }
    }

    /// The summed `dmlStats` of a script's child jobs (`jobs.list?parentJobId=`), or `None` when no child reported any or the list could not be read.
    fn child_dml(&self, parent: &JobRef) -> Option<crate::load::result::DmlCounts> {
        let mut total: Option<crate::load::result::DmlCounts> = None;
        let mut page: Option<String> = None;
        loop {
            let url = format!(
                "{}/bigquery/v2/projects/{}/jobs?parentJobId={}&projection=full&maxResults=1000{}",
                self.endpoint,
                parent.project,
                parent.job_id,
                page.as_deref()
                    .map(|t| format!("&pageToken={t}"))
                    .unwrap_or_default()
            );
            let listed = match self.get_json(&url, "jobs.list") {
                Ok(v) => v,
                Err(e) => {
                    log::warn!(
                        target: "rivet::load::bq_rest", "BigQuery jobs.list of script {} failed ({e:#}); its row counts are unknown",
                        parent.job_id
                    );
                    return None;
                }
            };
            for child in listed
                .get("jobs")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default()
            {
                if let Some(d) = dml_stats(child) {
                    total = Some(total.unwrap_or_default().plus(d));
                }
            }
            match listed.get("nextPageToken").and_then(Value::as_str) {
                Some(t) if !t.is_empty() => page = Some(t.to_string()),
                _ => return total,
            }
        }
    }

    /// Insert a query job under a client-chosen job id, so a request that times out or is refused transiently can be sent again without running the statement twice.
    fn insert_query_job(&self, sql: &str, labels: &BTreeMap<String, String>) -> Result<Value> {
        let job_id = new_job_id();
        let body = query_job_body(
            sql,
            labels,
            &self.project,
            self.location.as_deref(),
            &job_id,
        );
        self.insert_job(&job_id, &body)
    }

    /// Append every row of `dataset.source` to `dataset.dest` with a copy job, which BigQuery does not bill.
    pub(crate) fn copy_append(
        &self,
        dataset: &str,
        source: &str,
        dest: &str,
        labels: &BTreeMap<String, String>,
    ) -> Result<String> {
        let job_id = new_job_id();
        let body = copy_append_job_body(
            (&self.project, dataset, source, dest),
            labels,
            self.location.as_deref(),
            &job_id,
        );
        let job_ref = self.settle(self.insert_job(&job_id, &body)?)?;
        Ok(job_ref.job_id)
    }

    /// `jobs.insert` of `body` under `job_id`, retried on a transient answer.
    fn insert_job(&self, job_id: &str, body: &Value) -> Result<Value> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/jobs",
            self.endpoint, self.project
        );
        let mut last: anyhow::Error = no_attempt_made();
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if should_back_off(attempt) {
                wait_before(attempt);
            }
            let sent = self.authorized(self.http.post(&url))?.json(body).send();
            match sent {
                Ok(resp) => match insert_outcome(resp.status().as_u16()) {
                    InsertOutcome::Answered => return Self::read_json(resp, "jobs.insert"),
                    InsertOutcome::AlreadyExists => return self.fetch_inserted(job_id),
                    InsertOutcome::Transient => {
                        last = transient_reply(resp.status().as_u16());
                    }
                },
                Err(e) => {
                    last = anyhow::Error::surfaced(&codes::LOAD_WAREHOUSE_UNAVAILABLE, e)
                        .context("BigQuery jobs.insert request failed");
                }
            }
        }
        Err(last).context(crate::error::CodedError::new(
            crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
            format!("BigQuery jobs.insert kept failing after {MAX_TRANSIENT_RETRIES} retries"),
        ))
    }

    /// The job an earlier, unanswered insert created under `job_id`, fetched in the dataset's location.
    fn fetch_inserted(&self, job_id: &str) -> Result<Value> {
        let job_ref = JobRef {
            project: self.project.clone(),
            job_id: job_id.to_string(),
            location: self.fetch_location(),
        };
        self.get_json(&self.job_url(&job_ref), "jobs.get")
            .with_context(|| {
                format!("job {job_id} exists from an earlier insert but could not be fetched")
            })
    }

    /// The job's resource once it is DONE or failed, polled within `budget`; a job that outlasts it is cancelled.
    fn await_terminal(&self, job_ref: &JobRef, budget: Duration) -> Result<Value> {
        if let Some(job) = self.poll(job_ref, budget)? {
            return Ok(job);
        }
        let left = match cancel_job(self, job_ref).and_then(|()| self.poll(job_ref, CANCEL_GRACE)) {
            Ok(Some(job)) if was_cancelled(&job) => JobLeft::Cancelled,
            Ok(Some(job)) => return Ok(job),
            Ok(None) => JobLeft::MayStillRun(
                "the cancellation was sent and has not taken effect yet".to_string(),
            ),
            Err(e) => JobLeft::MayStillRun(format!("the cancellation failed: {e:#}")),
        };
        let waited = budget.as_secs();
        Err(wait_expired(&job_ref.job_id, waited, left).into())
    }

    /// Poll `jobs.get` until the job is DONE or failed; `None` when `budget` ends first.
    fn poll(&self, job_ref: &JobRef, budget: Duration) -> Result<Option<Value>> {
        let url = self.job_url(job_ref);
        let started = std::time::Instant::now();
        let mut attempt = 0_u32;
        loop {
            wait_before(attempt);
            let job = self.get_json(&url, "jobs.get")?;
            match job_outcome(&job) {
                JobOutcome::Done | JobOutcome::Failed(_) => return Ok(Some(job)),
                JobOutcome::Running if started.elapsed() >= budget => return Ok(None),
                JobOutcome::Running => attempt += 1,
            }
        }
    }

    fn job_url(&self, job_ref: &JobRef) -> String {
        format!(
            "{}/bigquery/v2/projects/{}/jobs/{}{}",
            self.endpoint,
            job_ref.project,
            job_ref.job_id,
            location_query(job_ref.location.as_deref())
        )
    }

    fn query_results_url(&self, job_ref: &JobRef) -> String {
        format!(
            "{}/bigquery/v2/projects/{}/queries/{}{}&maxResults=1",
            self.endpoint,
            job_ref.project,
            job_ref.job_id,
            match job_ref.location.as_deref() {
                Some(loc) => format!("?location={loc}"),
                None => "?".to_string(),
            }
        )
    }

    /// An idempotent GET with transient-failure retries.
    fn get_json(&self, url: &str, what: &str) -> Result<Value> {
        let resp = self.get_response(url, what)?;
        Self::read_json(resp, what)
    }

    /// [`BigQueryApi::get_json`] that reads a 404 as `None` — a resource that may not exist.
    fn get_json_if_found(&self, url: &str, what: &str) -> Result<Option<Value>> {
        let resp = self.get_response(url, what)?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        Self::read_json(resp, what).map(Some)
    }

    /// The non-transient response of an idempotent GET, retrying transient failures.
    fn get_response(&self, url: &str, what: &str) -> Result<reqwest::blocking::Response> {
        self.retried(what, || self.http.get(url))
    }

    /// The non-transient response of a request that changes nothing, retrying transient failures.
    fn retried(
        &self,
        what: &str,
        request: impl Fn() -> reqwest::blocking::RequestBuilder,
    ) -> Result<reqwest::blocking::Response> {
        let mut last: anyhow::Error = no_attempt_made();
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if should_back_off(attempt) {
                wait_before(attempt);
            }
            let sent = self.authorized(request())?.send();
            match sent {
                Ok(resp) if is_transient_status(resp.status().as_u16()) => {
                    last = transient_reply(resp.status().as_u16());
                }
                Ok(resp) => return Ok(resp),
                Err(e) => {
                    last = anyhow::Error::surfaced(&codes::LOAD_WAREHOUSE_UNAVAILABLE, e)
                        .context("BigQuery request failed")
                }
            }
        }
        Err(last).context(crate::error::CodedError::new(
            crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
            format!("BigQuery {what} kept failing after {MAX_TRANSIENT_RETRIES} retries"),
        ))
    }

    /// Turn a response into JSON, mapping a non-2xx into the API's own message.
    fn read_json(resp: reqwest::blocking::Response, what: &str) -> Result<Value> {
        let status = resp.status().as_u16();
        let body = resp.text().unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(api_refusal(status, &body, what));
        }
        serde_json::from_str(&body)
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("parsing the BigQuery {what} response as JSON"))
    }

    /// Attach the bearer token and, for a USER credential, the quota project BigQuery bills the call to.
    fn authorized(
        &self,
        req: reqwest::blocking::RequestBuilder,
    ) -> Result<reqwest::blocking::RequestBuilder> {
        let token = self.auth.access_token()?;
        let mut req = req.header("Authorization", format!("Bearer {}", token.expose()));
        if let Auth::Adc(src) = &self.auth
            && let Some(quota_project) = src.quota_project_header(&self.project)
        {
            req = req.header("x-goog-user-project", quota_project);
        }
        Ok(req)
    }
}

/// Reads the row access policies of a project's tables.
pub(crate) struct RowPolicyReader<'a> {
    api: &'a BigQueryApi,
}

impl RowPolicyReader<'_> {
    /// How many row access policies `dataset.table` has (`rowAccessPolicies.list`).
    pub(crate) fn count(&self, dataset: &str, table: &str) -> Result<usize> {
        let url = format!(
            "{}/bigquery/v2/projects/{}/datasets/{dataset}/tables/{table}/rowAccessPolicies",
            self.api.endpoint, self.api.project
        );
        Ok(self
            .api
            .get_json_if_found(&url, "rowAccessPolicies.list")?
            .as_ref()
            .and_then(|v| v.get("rowAccessPolicies"))
            .and_then(Value::as_array)
            .map_or(0, Vec::len))
    }

    /// Every row access policy of `dataset.table` with its grantees, or that this credential may not read them.
    pub(crate) fn read(&self, dataset: &str, table: &str) -> Result<RowPolicies> {
        let resource = format!(
            "projects/{}/datasets/{dataset}/tables/{table}/rowAccessPolicies",
            self.api.project
        );
        let list = format!("{}/bigquery/v2/{resource}", self.api.endpoint);
        let mut policies = Vec::new();
        let mut url = list.clone();
        loop {
            let resp = self.api.get_response(&url, "rowAccessPolicies.list")?;
            if resp.status().as_u16() == 403 {
                return denied(resp, "rowAccessPolicies.list");
            }
            let page = BigQueryApi::read_json(resp, "rowAccessPolicies.list")?;
            for listed in page
                .get("rowAccessPolicies")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let (id, filter) = parse_row_policy(listed)?;
                let asked = format!("{list}/{id}:getIamPolicy");
                let resp = self.api.retried("rowAccessPolicies.getIamPolicy", || {
                    self.api.http.post(&asked).json(&json!({}))
                })?;
                if resp.status().as_u16() == 403 {
                    return denied(resp, "rowAccessPolicies.getIamPolicy");
                }
                let members = policy_members(&BigQueryApi::read_json(
                    resp,
                    "rowAccessPolicies.getIamPolicy",
                )?);
                policies.push(RowPolicy {
                    id,
                    filter,
                    members,
                });
            }
            match page.get("nextPageToken").and_then(Value::as_str) {
                Some(token) => url = format!("{list}?pageToken={token}"),
                None => return Ok(RowPolicies::Read(policies)),
            }
        }
    }

    /// Whether row access policies apply to a table `sql` reads, from a dry run, which costs nothing and needs no right on the policies.
    pub(crate) fn govern(&self, sql: &str, labels: &BTreeMap<String, String>) -> Result<bool> {
        let job_id = new_job_id();
        let location = self.api.location.as_deref();
        let mut body = query_job_body(sql, labels, &self.api.project, location, &job_id);
        body.pointer_mut("/configuration")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                crate::error::coded(
                    crate::error::codes::INTERNAL_LOAD_INVARIANT,
                    "bigquery: a query job body holds no configuration",
                )
            })?
            .insert("dryRun".into(), json!(true));
        let job = self.api.insert_job(&job_id, &body)?;
        if let JobOutcome::Failed(detail) = job_outcome(&job) {
            return Err(job_failed(&job_id, &detail, &job));
        }
        Ok(job
            .pointer("/statistics/rowLevelSecurityStatistics/rowLevelSecurityApplied")
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }
}

/// A 403 of `what` as [`RowPolicies::Denied`] when it refuses the credential; any other 403 (a quota) is an error.
fn denied(resp: reqwest::blocking::Response, what: &str) -> Result<RowPolicies> {
    let body = resp.text().unwrap_or_default();
    let detail = api_error_detail(403, &body);
    match api_error_reasons(&body).iter().any(|r| r == "accessDenied") {
        true => Ok(RowPolicies::Denied(format!("{what}: {detail}"))),
        false => Err(api_refusal(403, &body, what)),
    }
}

/// The error of a non-2xx answer to `what`, coded by its status, or as a busy service when BigQuery documents the reason in `body` as retryable: a rate limit comes as HTTP 403.
fn api_refusal(status: u16, body: &str, what: &str) -> anyhow::Error {
    let detail = api_error_detail(status, body);
    let reasons = api_error_reasons(body);
    let refusal = Refusal::of(reasons.first().map(String::as_str), &detail);
    let busy = reasons
        .iter()
        .any(|r| TRANSIENT_JOB_REASONS.contains(&r.as_str()));
    let code = match busy {
        true => codes::LOAD_WAREHOUSE_UNAVAILABLE,
        false => crate::load::warehouse_http_code(status),
    };
    Refusal::stop(refusal, code, format!("BigQuery {what} failed: {detail}"))
}

/// Which token source wins, given what is available.
pub(crate) fn choose_token_source<A>(static_token: Option<&str>, adc: Option<A>) -> TokenChoice<A> {
    match (static_token, adc) {
        (Some(t), _) if !t.trim().is_empty() => TokenChoice::Static(Secret::new(t.to_string())),
        (_, Some(adc)) => TokenChoice::Adc(adc),
        (_, None) => TokenChoice::GcloudCli,
    }
}

/// The choice [`choose_token_source`] makes, with what it signs in by.
pub(crate) enum TokenChoice<A> {
    Static(Secret),
    Adc(A),
    GcloudCli,
}

impl Auth {
    /// The token source of a load run as `credential`.
    fn resolve(
        http: &reqwest::blocking::Client,
        credential: &DestinationCredential,
    ) -> Result<Self> {
        let static_token = crate::host_env::EnvVar::BqAccessToken.var().ok();
        let static_given = static_token
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty());
        if let DestinationCredential::GcsKeyFile(path) = seeded!(
            "destination-credential-read-by-one-leg",
            &DestinationCredential::Ambient,
            credential
        ) {
            if static_given {
                crate::rivet_bail!(
                    crate::error::codes::CONFIG_DESTINATION_AUTH_INVALID,
                    "destination.credentials_file '{path}' names a service-account key and RIVET_BQ_ACCESS_TOKEN names a token: a load signs as one identity.\n  Fix: unset RIVET_BQ_ACCESS_TOKEN to load as the key, or remove credentials_file to load with the token."
                );
            }
            return Self::named_key(http, path);
        }
        if let Some(tok) = static_token.as_deref()
            && static_given
        {
            return Ok(Auth::Static(Secret::new(tok.to_string())));
        }
        let adc = gcp_auth::load_adc_credentials()?;
        match choose_token_source(static_token.as_deref(), adc) {
            TokenChoice::Static(token) => Ok(Auth::Static(token)),
            TokenChoice::Adc(adc) => {
                let src = gcp_auth::shared_blocking_source(adc, http);
                log::info!(
                    target: "rivet::load::bq_rest", "BigQuery: authenticating with ADC {} credentials as {}",
                    src.credential_kind(),
                    src.principal()
                );
                Ok(Auth::Adc(src))
            }
            TokenChoice::GcloudCli => Ok(Auth::GcloudCli),
        }
    }

    /// The token source minted in process from the service-account key file `path`.
    fn named_key(http: &reqwest::blocking::Client, path: &str) -> Result<Self> {
        let key = crate::config::credential_file::google_key("destination.credentials_file", path)?;
        let creds = gcp_auth::parse_adc_file(&String::from_utf8_lossy(&key))?.ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::DEST_CREDENTIALS_INVALID,
                format!(
                    "destination.credentials_file '{path}' is a key rivet cannot mint a BigQuery token from (only a service_account key is signed in process).\n  Fix: point credentials_file at a service-account key JSON, or remove it to load with the ambient Google credentials (ADC)."
                ),
            )
        })?;
        let src = gcp_auth::shared_blocking_source(creds, http);
        log::info!(
            target: "rivet::load::bq_rest", "BigQuery: authenticating with the destination's {} key as {}",
            src.credential_kind(),
            src.principal()
        );
        Ok(Auth::Adc(src))
    }

    fn access_token(&self) -> Result<Secret> {
        match self {
            Auth::Static(t) => Ok(t.clone()),
            Auth::Adc(src) => src.access_token(),
            Auth::GcloudCli => mint_token_via_gcloud_cli(),
        }
    }
}

/// The fallback's argv, as a VALUE rather than a literal buried in the spawn.
pub(crate) const GCLOUD_TOKEN_ARGV: [&str; 3] =
    ["auth", "application-default", "print-access-token"];

/// How long `gcloud` may take to print a token.
const GCLOUD_WAIT: Duration = Duration::from_mins(1);

/// The ONE place rivet still shells out for BigQuery, and only for a token.
fn mint_token_via_gcloud_cli() -> Result<Secret> {
    mint_token_via("gcloud", GCLOUD_WAIT)
}

/// What `program` printed for [`GCLOUD_TOKEN_ARGV`] within `wait`, given no credential of rivet's and nothing to prompt on; past `wait` its whole process group is killed.
fn token_output(program: &str, wait: Duration) -> Result<std::process::Output> {
    use std::os::unix::process::CommandExt as _;
    let mut command = std::process::Command::new(program);
    command
        .args(GCLOUD_TOKEN_ARGV)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .process_group(0);
    for name in seeded!(
        "gcloud-is-given-every-variable",
        std::collections::BTreeSet::new(),
        crate::host_env::withheld_from_a_child()
    ) {
        command.env_remove(name);
    }
    let child = command
        .spawn()
        .or_code(&codes::LOAD_WAREHOUSE_AUTH_FAILED)
        .context(
            "no ADC credentials rivet can mint in process (authorized_user / service_account) \
             and `gcloud` is not on PATH — run `gcloud auth application-default login`, point \
             GOOGLE_APPLICATION_CREDENTIALS at a service-account key file, or set \
             RIVET_BQ_ACCESS_TOKEN",
        )?;
    let group = rustix::process::Pid::from_child(&child);
    let (tell, told) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || tell.send(child.wait_with_output()));
    let wait = seeded!(
        "gcloud-waited-for-without-limit",
        Duration::from_secs(30),
        wait
    );
    let Ok(answer) = told.recv_timeout(wait) else {
        crate::error::best_effort(
            "stopping gcloud",
            rustix::process::kill_process_group(group, rustix::process::Signal::KILL),
        );
        crate::rivet_bail!(
            codes::LOAD_WAREHOUSE_AUTH_FAILED,
            "`gcloud auth application-default print-access-token` gave no token in {} s and was stopped.\n  Fix: run it by hand to see what it waits for, or give rivet a credential it reads itself: `gcloud auth application-default login`, GOOGLE_APPLICATION_CREDENTIALS, or RIVET_BQ_ACCESS_TOKEN.",
            wait.as_secs()
        );
    };
    answer
        .or_code(&codes::LOAD_WAREHOUSE_AUTH_FAILED)
        .context("reading what `gcloud` printed")
}

/// The token `program` prints for the application-default credentials.
fn mint_token_via(program: &str, wait: Duration) -> Result<Secret> {
    let out = token_output(program, wait)?;
    if !out.status.success() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_WAREHOUSE_AUTH_FAILED,
            "`gcloud auth application-default print-access-token` failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let token = Secret::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
    if token.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::LOAD_WAREHOUSE_AUTH_FAILED,
            "`gcloud auth print-access-token` returned an empty token"
        );
    }
    Ok(token)
}

/// The `jobReference` of a `jobs.insert` body, with the location when one is set.
fn job_reference(project: &str, job_id: &str, location: Option<&str>) -> Value {
    let mut reference = serde_json::Map::new();
    reference.insert("projectId".to_string(), json!(project));
    reference.insert("jobId".to_string(), json!(job_id));
    reference.extend(location.map(|loc| ("location".to_string(), json!(loc))));
    Value::Object(reference)
}

/// The `jobs.insert` body for a query job: the statement, `useLegacySql:false` (the CLI's `--use_legacy_sql=false`), and the cost-attribution labels in `configuration.labels`.
pub(crate) fn query_job_body(
    sql: &str,
    labels: &BTreeMap<String, String>,
    project: &str,
    location: Option<&str>,
    job_id: &str,
) -> Value {
    json!({
        "configuration": {
            "query": { "query": sql, "useLegacySql": false },
            "labels": labels,
        },
        "jobReference": job_reference(project, job_id, location),
    })
}

/// The `jobs.insert` body for a copy job appending `(project, dataset, source, dest)`'s source into its dest.
pub(crate) fn copy_append_job_body(
    (project, dataset, source, dest): (&str, &str, &str, &str),
    labels: &BTreeMap<String, String>,
    location: Option<&str>,
    job_id: &str,
) -> Value {
    let table = |t: &str| json!({ "projectId": project, "datasetId": dataset, "tableId": t });
    json!({
        "configuration": {
            "copy": {
                "sourceTable": table(source),
                "destinationTable": table(dest),
                "writeDisposition": "WRITE_APPEND",
                "createDisposition": "CREATE_NEVER",
            },
            "labels": labels,
        },
        "jobReference": job_reference(project, job_id, location),
    })
}

/// A job id unique to this process and moment.
pub(crate) fn new_job_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0);
    format!(
        "rivet_{micros:x}_{:x}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// What an insert's HTTP status means for a job sent under a client id.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InsertOutcome {
    /// BigQuery answered — a job body, or a refusal to report.
    Answered,
    /// An earlier, unanswered attempt created the job: fetch it.
    AlreadyExists,
    /// Rate limit or server fault: send the same body again.
    Transient,
}

pub(crate) fn insert_outcome(status: u16) -> InsertOutcome {
    match status {
        409 => InsertOutcome::AlreadyExists,
        s if is_transient_status(s) => InsertOutcome::Transient,
        _ => InsertOutcome::Answered,
    }
}

/// The `location` a `datasets.get` resource reports.
pub(crate) fn parse_dataset_location(meta: &Value) -> Option<String> {
    meta.get("location")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The identity a job is polled by.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct JobRef {
    pub(crate) project: String,
    pub(crate) job_id: String,
    pub(crate) location: Option<String>,
}

/// Read the `jobReference` out of an inserted job.
pub(crate) fn parse_job_reference(job: &Value, fallback_project: &str) -> Result<JobRef> {
    let r = job.get("jobReference");
    let job_id = r
        .and_then(|r| r.get("jobId"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery jobs.insert returned no jobReference.jobId",
            )
        })?;
    Ok(JobRef {
        project: r
            .and_then(|r| r.get("projectId"))
            .and_then(Value::as_str)
            .unwrap_or(fallback_project)
            .to_string(),
        job_id: job_id.to_string(),
        location: r
            .and_then(|r| r.get("location"))
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

/// A terminal job as the journal keeps it: its id, the bytes it processed and billed, and its `dmlStats` (BigQuery sends each count as a string.
pub(crate) fn warehouse_job(job_id: &str, job: &Value) -> crate::load::result::WarehouseJob {
    let query = job.get("statistics").and_then(|s| s.get("query"));
    let number = |key: &str| query.and_then(|q| q.get(key)).and_then(json_u64);
    crate::load::result::WarehouseJob {
        id: job_id.to_string(),
        bytes_processed: number("totalBytesProcessed"),
        bytes_billed: number("totalBytesBilled"),
        dml: dml_stats(job),
    }
}

/// `statistics.query.dmlStats` of a job, or `None` when it reports none.
fn dml_stats(job: &Value) -> Option<crate::load::result::DmlCounts> {
    let dml = job.get("statistics")?.get("query")?.get("dmlStats")?;
    let count = |key: &str| dml.get(key).and_then(json_u64).unwrap_or(0);
    Some(crate::load::result::DmlCounts {
        inserted: count("insertedRowCount"),
        updated: count("updatedRowCount"),
        deleted: count("deletedRowCount"),
    })
}

/// Whether the job is a multi-statement script, whose DML is reported by its children.
fn is_script(job: &Value) -> bool {
    job.get("statistics")
        .and_then(|s| s.get("query"))
        .and_then(|q| q.get("statementType"))
        .and_then(Value::as_str)
        == Some("SCRIPT")
}

/// A count BigQuery sends as a decimal string (or, from a stand, a number).
fn json_u64(v: &Value) -> Option<u64> {
    v.as_str()
        .and_then(|s| s.parse().ok())
        .or_else(|| v.as_u64())
}

/// Where a polled job stands.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JobOutcome {
    Running,
    Done,
    Failed(String),
}

/// The stop of a wait for the job `job_id` that ran out after `seconds`.
fn wait_expired(job_id: &str, seconds: u64, left: JobLeft) -> crate::load::JobWaitTimeout {
    let check = format!(
        "SELECT state, error_result FROM `region-<your dataset's region>`.\
         INFORMATION_SCHEMA.JOBS WHERE job_id = '{job_id}'"
    );
    crate::load::JobWaitTimeout::of(("bigquery", "job"), job_id, seconds, left, &check)
}

/// Ask BigQuery to cancel a job (`jobs.cancel`), which answers before the job has ended.
fn cancel_job(api: &BigQueryApi, job_ref: &JobRef) -> Result<()> {
    if seeded!("expired-warehouse-job-left-running", true, false) {
        return Ok(());
    }
    let url = format!(
        "{}/bigquery/v2/projects/{}/jobs/{}/cancel{}",
        api.endpoint,
        job_ref.project,
        job_ref.job_id,
        location_query(job_ref.location.as_deref())
    );
    let resp = api.retried("jobs.cancel", || api.http.post(&url).json(&json!({})))?;
    BigQueryApi::read_json(resp, "jobs.cancel").map(|_| ())
}

/// Whether a job ended because it was cancelled (`errorResult.reason` `stopped`).
fn was_cancelled(job: &Value) -> bool {
    job.pointer("/status/errorResult/reason")
        .and_then(Value::as_str)
        == Some("stopped")
}

/// The success verdict, and the ONLY one: `status.errorResult`.
pub(crate) fn job_outcome(job: &Value) -> JobOutcome {
    let status = job.get("status");
    if let Some(err) = status.and_then(|s| s.get("errorResult")) {
        return JobOutcome::Failed(job_error_detail(err, status.and_then(|s| s.get("errors"))));
    }
    match status.and_then(|s| s.get("state")).and_then(Value::as_str) {
        Some("DONE") => JobOutcome::Done,
        _ => JobOutcome::Running,
    }
}

/// The user-visible reason a job failed: `errorResult.message`, then any `errors[]` message that says something new, `|`-joined.
fn job_error_detail(error_result: &Value, errors: Option<&Value>) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(m) = error_result.get("message").and_then(Value::as_str) {
        parts.push(m.trim().to_string());
    }
    for m in errors
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter_map(|e| e.get("message").and_then(Value::as_str))
    {
        let m = m.trim().to_string();
        if !parts.contains(&m) {
            parts.push(m);
        }
    }
    if parts.is_empty() {
        parts.push(format!(
            "reason: {}",
            error_result
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
        ));
    }
    parts.join(" | ")
}

/// The failure message a caller sees, naming the job so the operator can look it up in `INFORMATION_SCHEMA.JOBS` / the console.
pub(crate) fn job_failed_message(job_id: &str, detail: &str) -> String {
    format!("BigQuery job {job_id} failed: {detail}")
}

/// The `errorResult.reason`s BigQuery documents as retryable (<https://docs.cloud.google.com/bigquery/docs/error-messages>).
const TRANSIENT_JOB_REASONS: [&str; 6] = [
    "backendError",
    "internalError",
    "jobBackendError",
    "jobInternalError",
    "rateLimitExceeded",
    "jobRateLimitExceeded",
];

/// What BigQuery's answer says of a failure rivet acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// A name of the statement is not there.
    NotFound,
    /// The job touches more partitions than one job may; BigQuery says it in words alone.
    PartitionLimit,
}

impl Refusal {
    /// The refusal in an answer of `reason` and the words `detail`.
    pub(crate) fn of(reason: Option<&str>, detail: &str) -> Option<Self> {
        if reason == Some("notFound") {
            return Some(Self::NotFound);
        }
        let words = detail.to_lowercase();
        let over = crate::error::states_code(&words, "4000")
            || words.contains("quota")
            || words.contains("exceed");
        (words.contains("partition") && over).then_some(Self::PartitionLimit)
    }

    /// The stop under `code` with `message`, marked with what the answer refused.
    fn stop(refusal: Option<Self>, code: crate::error::Code, message: String) -> anyhow::Error {
        let stop = crate::error::CodedError::new(code, message);
        anyhow::Error::new(match refusal {
            Some(refusal) => stop.ruled(refusal),
            None => stop,
        })
    }
}

/// A job that reached DONE with an `errorResult`.
pub(crate) fn job_failed(job_id: &str, detail: &str, job: &Value) -> anyhow::Error {
    let message = job_failed_message(job_id, detail);
    let reason = job
        .pointer("/status/errorResult/reason")
        .and_then(Value::as_str);
    let refusal = Refusal::of(reason, detail);
    match reason.filter(|r| {
        seeded!(
            "bigquery-transient-job-error-final",
            false,
            TRANSIENT_JOB_REASONS.contains(r)
        )
    }) {
        Some(reason) => Refusal::stop(
            refusal,
            crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
            format!("{message} (reason {reason}, which BigQuery documents as retryable)"),
        ),
        None => Refusal::stop(
            refusal,
            crate::error::codes::LOAD_WAREHOUSE_REJECTED,
            message,
        ),
    }
}

/// One transient answer of a retried request; the last one is what the caller reports.
fn transient_reply(status: u16) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::LOAD_WAREHOUSE_UNAVAILABLE,
        format!("BigQuery replied HTTP {status} (transient)"),
    )
}

/// What `datasets.get` answered for one dataset.
pub enum Dataset {
    Found(Value),
    Missing,
    Denied(String),
}

/// One row access policy: its name, its filter and who sees the rows the filter admits.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RowPolicy {
    pub(crate) id: String,
    pub(crate) filter: String,
    pub(crate) members: Vec<String>,
}

/// The row access policies of a table: read whole, or refused to this credential with BigQuery's words.
#[derive(Debug, PartialEq)]
pub(crate) enum RowPolicies {
    Read(Vec<RowPolicy>),
    Denied(String),
}

/// The name and filter of one `rowAccessPolicies.list` entry.
fn parse_row_policy(listed: &Value) -> Result<(String, String)> {
    let text = |at: &str| listed.pointer(at).and_then(Value::as_str).map(String::from);
    text("/rowAccessPolicyReference/policyId")
        .zip(text("/filterPredicate"))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery rowAccessPolicies.list returned a policy without its name or filter",
            )
        })
}

/// Everyone a policy's `getIamPolicy` answer grants the filtered rows to.
fn policy_members(iam: &Value) -> Vec<String> {
    iam.get("bindings")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|b| b.get("members").and_then(Value::as_array))
        .flatten()
        .filter_map(|m| m.as_str().map(String::from))
        .collect()
}

/// The `reason` of every entry of a JSON-API error body's `error.errors`.
fn api_error_reasons(body: &str) -> Vec<String> {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.pointer("/error/errors").cloned())
        .and_then(|e| e.as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|e| e.get("reason").and_then(Value::as_str).map(str::to_string))
        .collect()
}

/// The reason behind a non-2xx JSON-API reply.
pub(crate) fn api_error_detail(status: u16, body: &str) -> String {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let err = parsed.as_ref().and_then(|v| v.get("error"));
    if let Some(err) = err {
        let detail = job_error_detail(err, err.get("errors"));
        if !detail.is_empty() {
            return format!("HTTP {status}: {detail}");
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return format!("HTTP {status} (empty response body)");
    }
    format!("HTTP {status}: {}", truncate(trimmed, 500))
}

/// The first cell of the first row of a `getQueryResults` reply, as a `u64`.
pub(crate) fn parse_first_row(results: &Value) -> Result<Vec<Option<String>>> {
    let fields = results
        .get("rows")
        .and_then(Value::as_array)
        .and_then(|rows| rows.first())
        .and_then(|row| row.get("f"))
        .and_then(Value::as_array)
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery getQueryResults returned no rows[0].f",
            )
        })?;
    Ok(fields
        .iter()
        .map(|f| match f.get("v") {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
            Some(Value::Bool(b)) => Some(b.to_string()),
            _ => None,
        })
        .collect())
}

pub(crate) fn parse_scalar_u64(results: &Value) -> Result<u64> {
    let cell = results
        .get("rows")
        .and_then(Value::as_array)
        .and_then(|rows| rows.first())
        .and_then(|row| row.get("f"))
        .and_then(Value::as_array)
        .and_then(|fields| fields.first())
        .and_then(|f| f.get("v"))
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery getQueryResults returned no rows[0].f[0].v",
            )
        })?;
    #[expect(clippy::wildcard_enum_match_arm)]
    match cell {
        Value::String(s) => s
            .parse::<u64>()
            .or_code(&codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE)
            .with_context(|| format!("BigQuery returned a non-numeric count: {s}")),
        Value::Number(n) => n.as_u64().ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
                "BigQuery returned a count that is not a non-negative integer",
            )
        }),
        other => crate::rivet_bail!(
            crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
            "BigQuery returned a count of an unexpected JSON type: {other}"
        ),
    }
}

/// `?location=<loc>` when the job has one, else empty.
fn location_query(location: Option<&str>) -> String {
    location
        .map(|l| format!("?location={l}"))
        .unwrap_or_default()
}

/// Whether a `tables.get` resource describes a TABLE — a view (or anything else) is not one.
fn is_table(meta: &Value) -> bool {
    meta.get("type").and_then(Value::as_str) == Some("TABLE")
}

/// The kind a `tables.get` resource names; a clone is a `TABLE`, and no resource is a free name.
pub(crate) fn kind_of_resource(meta: Option<&Value>) -> Result<crate::load::ObjectKind> {
    let Some(meta) = meta else {
        return Ok(crate::load::ObjectKind::Absent);
    };
    let kind = meta.get("type").and_then(Value::as_str).ok_or_else(|| {
        crate::error::coded(
            crate::error::codes::LOAD_WAREHOUSE_ANSWER_UNREADABLE,
            "BigQuery tables.get returned no type",
        )
    })?;
    Ok(match kind {
        "TABLE" => crate::load::ObjectKind::Table,
        "VIEW" => crate::load::ObjectKind::View,
        _ => crate::load::ObjectKind::Other,
    })
}

#[test]
fn a_job_wait_timeout_names_the_job_and_how_long_it_waited() {
    let left = JobLeft::MayStillRun("no answer".into());
    assert_eq!(
        crate::bq_rest::wait_expired("job_42", 900, left).to_string(),
        "bigquery: stopped waiting for job `job_42` after 900s, and could not see it cancelled \
         (no answer): the job may still be RUNNING, so check it there before re-running: SELECT \
         state, error_result FROM `region-<your dataset's region>`.INFORMATION_SCHEMA.JOBS WHERE \
         job_id = 'job_42'. An append mode that re-consumes the same runs would double them"
    );
}

#[cfg(test)]
mod tests {
    use crate::bq_rest::mint_token_via;
    use crate::error::codes;
    /// The API endpoint is Google's by default; a remote `http://` override that would carry the bearer token is refused by code, https and loopback are taken.
    #[test]
    fn a_remote_plaintext_api_endpoint_is_refused() {
        assert_eq!(
            crate::bq_rest::api_endpoint(None).unwrap(),
            crate::bq_rest::DEFAULT_ENDPOINT
        );
        assert_eq!(
            crate::bq_rest::api_endpoint(Some(String::new())).unwrap(),
            crate::bq_rest::DEFAULT_ENDPOINT
        );
        for ok in [
            "https://bq.example.com",
            "http://127.0.0.1:9050",
            "http://localhost:9050",
        ] {
            assert_eq!(crate::bq_rest::api_endpoint(Some(ok.into())).unwrap(), ok);
        }
        let e = crate::bq_rest::api_endpoint(Some("http://bq.internal:9050".into())).unwrap_err();
        assert_eq!(
            crate::error::error_code(&e),
            Some("RIVET_CONFIG_REMOTE_PLAINTEXT")
        );
        let text = format!("{e:#}");
        assert!(text.contains("`bq.internal:9050`"), "{text}");
        assert!(text.contains("Unset `RIVET_BQ_API_ENDPOINT`"), "{text}");
    }

    /// A request through the shared client ends at `HTTP_TIMEOUT`.
    #[test]
    fn the_shared_client_gives_up_on_a_silent_server_at_the_http_timeout() {
        let silent = crate::test_stub::bind();
        let url = format!("http://{}/", silent.local_addr().unwrap());
        let http = crate::bq_rest::shared_http().expect("the shared client");
        let (tx, rx) = std::sync::mpsc::channel();
        let asked = std::time::Instant::now();
        std::thread::spawn(move || {
            tx.send(http.get(url).send().map(drop).map_err(|e| e.is_timeout()))
        });
        let answer = rx
            .recv_timeout(crate::bq_rest::HTTP_TIMEOUT * 10)
            .expect("the request is still waiting at ten times HTTP_TIMEOUT");
        assert_eq!(
            answer,
            Err(true),
            "a silent server ends the request by its timeout"
        );
        assert!(
            asked.elapsed() >= crate::bq_rest::HTTP_TIMEOUT,
            "the request ended {:?} after it was sent, before HTTP_TIMEOUT",
            asked.elapsed()
        );
    }

    /// A clone is a `TABLE` to `tables.get`; a snapshot, an external table and a materialized view are none of rivet's kinds.
    #[test]
    fn a_table_resource_names_its_kind_and_no_resource_is_a_free_name() {
        use crate::load::ObjectKind;
        let kind = |json: &str| {
            crate::bq_rest::kind_of_resource(Some(&serde_json::from_str(json).unwrap()))
        };
        assert_eq!(
            crate::bq_rest::kind_of_resource(None).unwrap(),
            ObjectKind::Absent
        );
        assert_eq!(kind(r#"{"type":"TABLE"}"#).unwrap(), ObjectKind::Table);
        assert_eq!(
            kind(r#"{"type":"TABLE","cloneDefinition":{"cloneTime":"2026-10-07T00:00:00Z"}}"#)
                .unwrap(),
            ObjectKind::Table
        );
        assert_eq!(kind(r#"{"type":"VIEW"}"#).unwrap(), ObjectKind::View);
        for other in ["SNAPSHOT", "EXTERNAL", "MATERIALIZED_VIEW"] {
            assert_eq!(
                kind(&format!(r#"{{"type":"{other}"}}"#)).unwrap(),
                ObjectKind::Other
            );
        }
        let err = kind(r#"{"id":"p:d.t"}"#).unwrap_err().to_string();
        assert!(err.contains("returned no type"), "{err}");
    }

    /// Clients built for different tables share one token source per principal.
    #[test]
    fn clients_for_one_principal_share_one_token_source() {
        let adc = |refresh: &str| {
            crate::gcp_auth::parse_adc_file(&format!(
                r#"{{"type":"authorized_user","client_id":"gcloud-shared-client","client_secret":"s","refresh_token":"{refresh}"}}"#
            ))
            .unwrap()
            .unwrap()
        };
        let http = crate::http::test_client();
        let a = gcp_auth::shared_blocking_source(adc("user-a-refresh"), &http);
        let b = gcp_auth::shared_blocking_source(adc("user-a-refresh"), &http);
        let other = gcp_auth::shared_blocking_source(adc("user-b-refresh"), &http);
        assert!(std::sync::Arc::ptr_eq(&a, &b), "one identity, one cache");
        assert!(
            !std::sync::Arc::ptr_eq(&a, &other),
            "two gcloud users share the OAuth client id and must still not share a token"
        );
    }

    use crate::bq_rest::stand::StandApi as _;
    use crate::bq_rest::{
        Auth, BigQueryApi, DEFAULT_ENDPOINT, GCLOUD_TOKEN_ARGV, InsertOutcome, JOB_POLL_DEADLINE,
        JobOutcome, JobRef, RowPolicies, RowPolicy, TokenChoice, api_error_detail,
        choose_token_source, copy_append_job_body, insert_outcome, is_table, job_failed,
        job_outcome, location_query, new_job_id, parse_dataset_location, parse_first_row,
        parse_job_reference, parse_scalar_u64, query_job_body, stand, transient_reply,
    };
    use crate::error::retry::{MAX_TRANSIENT_RETRIES, is_transient_status, should_back_off};
    use crate::gcp_auth;
    use crate::secret::Secret;
    use anyhow::Result;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// The compaction probe reads one row of mixed cells.
    #[test]
    fn the_first_row_keeps_every_cell_and_a_missing_row_is_an_error() {
        let results = serde_json::json!({
            "rows": [{ "f": [ { "v": "35" }, { "v": "2024-01-01" }, { "v": null }, { "v": 7 }, { "v": true } ] }]
        });
        assert_eq!(
            parse_first_row(&results).unwrap(),
            vec![
                Some("35".to_string()),
                Some("2024-01-01".to_string()),
                None,
                Some("7".to_string()),
                Some("true".to_string())
            ]
        );
        let err = parse_first_row(&serde_json::json!({ "rows": [] }))
            .unwrap_err()
            .to_string();
        assert!(err.contains("no rows[0].f"), "{err}");
    }

    /// An executable stand-in for `gcloud` that runs `script`, in a directory that lives as long as the test.
    fn stand_in(script: &str) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gcloud");
        std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .unwrap();
        let program = path.to_str().unwrap().to_string();
        (dir, program)
    }

    /// A `gcloud` that never answers ends the load with a code and is stopped with what it started, and one that answers gives its token.
    #[test]
    fn a_silent_gcloud_is_stopped_with_its_children_at_the_limit() {
        let (dir, program) = stand_in("sleep 600 &\necho $! > \"$(dirname \"$0\")/pid\"\nwait");
        let started = std::time::Instant::now();
        let refused = mint_token_via(&program, Duration::from_secs(1)).unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "waited past the limit"
        );
        assert_eq!(
            crate::error::code_of(&refused),
            Some(codes::LOAD_WAREHOUSE_AUTH_FAILED)
        );
        assert!(
            format!("{refused:#}").contains("gave no token in 1 s"),
            "{refused:#}"
        );
        let sleeper = std::fs::read_to_string(dir.path().join("pid")).unwrap();
        let state = format!("/proc/{}/stat", sleeper.trim());
        let gone = (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            std::fs::read_to_string(&state).map_or(true, |s| s.contains(") Z "))
        });
        assert!(gone, "the process gcloud started is still running");

        let (_dir, program) = stand_in("echo ya29.token-of-the-stand-in");
        let token = mint_token_via(&program, Duration::from_secs(20)).unwrap();
        assert_eq!(token.expose(), "ya29.token-of-the-stand-in");
    }

    /// `gcloud` is not given a variable the config names as a credential, and still has the PATH it runs on.
    #[test]
    fn gcloud_is_not_given_a_credential_of_rivets() {
        crate::host_env::note_credential("CARGO_PKG_NAME");
        let (_dir, program) = stand_in("echo \"${CARGO_PKG_NAME-withheld} ${PATH:+path}\"");
        let printed = mint_token_via(&program, Duration::from_secs(20)).unwrap();
        assert_eq!(printed.expose(), "withheld path");
    }

    /// The gcloud fallback must ask for the APPLICATION-DEFAULT token, not the logged-in user's.
    #[test]
    fn the_gcloud_fallback_asks_for_the_application_default_token() {
        assert_eq!(
            GCLOUD_TOKEN_ARGV,
            ["auth", "application-default", "print-access-token"],
            "the fallback must mint the APPLICATION-DEFAULT token — the bare verb \
             authenticates as whatever human gcloud is logged in as while the GCS \
             leg uses the configured service account, so one load acts as two \
             identities and the warehouse audit trail becomes fiction"
        );
        assert!(
            GCLOUD_TOKEN_ARGV.contains(&"application-default"),
            "guard the guard: the ADC segment is the whole point of this argv"
        );
    }

    fn labels() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("managed_by".to_string(), "rivet".to_string()),
            ("rivet_op".to_string(), "load".to_string()),
        ])
    }

    /// The insert body must put the statement where BigQuery reads it, disable legacy SQL (the CLI's `--use_legacy_sql=false`), and put the labels in `configuration.labels`.
    #[test]
    fn query_job_body_carries_sql_and_labels_where_bigquery_reads_them() {
        let b = query_job_body("SELECT 1", &labels(), "proj", None, "rivet_1");
        assert_eq!(b["configuration"]["query"]["query"], "SELECT 1");
        assert_eq!(b["configuration"]["query"]["useLegacySql"], false);
        assert_eq!(b["configuration"]["labels"]["managed_by"], "rivet");
        assert_eq!(b["configuration"]["labels"]["rivet_op"], "load");
        assert_eq!(b["jobReference"]["jobId"], "rivet_1");
        assert_eq!(b["jobReference"]["projectId"], "proj");
        assert!(b["jobReference"].get("location").is_none(), "{b}");
    }

    #[test]
    fn a_copy_job_appends_into_an_existing_table_and_never_creates_one() {
        let b = copy_append_job_body(
            ("proj", "ds", "t__changes__staging", "t__changes"),
            &labels(),
            Some("EU"),
            "rivet_3",
        );
        let copy = &b["configuration"]["copy"];
        assert_eq!(
            copy["sourceTable"],
            json!({"projectId": "proj", "datasetId": "ds", "tableId": "t__changes__staging"})
        );
        assert_eq!(
            copy["destinationTable"],
            json!({"projectId": "proj", "datasetId": "ds", "tableId": "t__changes"})
        );
        assert_eq!(
            copy["writeDisposition"], "WRITE_APPEND",
            "a truncate would drop the buffer"
        );
        assert_eq!(copy["createDisposition"], "CREATE_NEVER");
        assert_eq!(b["configuration"]["labels"]["rivet_op"], "load");
        assert_eq!(b["jobReference"]["jobId"], "rivet_3");
        assert_eq!(b["jobReference"]["location"], "EU");
    }

    #[test]
    fn query_job_body_pins_the_location_when_one_is_configured() {
        let b = query_job_body("SELECT 1", &labels(), "proj", Some("EU"), "rivet_2");
        assert_eq!(b["jobReference"]["location"], "EU");
        assert_eq!(b["jobReference"]["projectId"], "proj");
        assert_eq!(b["jobReference"]["jobId"], "rivet_2");
    }

    /// A job inserted under the client's id whose insert never answered is fetched by `jobs.get`, which 404s on a single-region dataset without `?location=`.
    #[test]
    fn a_dataset_resource_names_the_location_the_fetch_polls_in() {
        assert_eq!(
            parse_dataset_location(&json!({"location": "europe-west2"})).as_deref(),
            Some("europe-west2")
        );
        assert_eq!(parse_dataset_location(&json!({"location": ""})), None);
        assert_eq!(parse_dataset_location(&json!({"id": "p:d"})), None);
    }

    /// The fetch of an unanswered insert polls in the configured location when there is one, and asks nothing of a client that knows no dataset.
    #[test]
    fn fetch_location_prefers_the_configured_one_and_needs_a_dataset_otherwise() {
        let api = |location: Option<&str>, dataset: Option<&str>| BigQueryApi {
            project: "p".into(),
            location: location.map(str::to_string),
            dataset: dataset.map(str::to_string),
            dataset_location: std::sync::OnceLock::new(),
            endpoint: "https://e".into(),
            http: crate::http::test_client(),
            auth: Auth::Static(Secret::new("t")),
            journal: Default::default(),
        };
        assert_eq!(
            api(Some("EU"), Some("d")).fetch_location().as_deref(),
            Some("EU")
        );
        assert_eq!(api(None, None).fetch_location(), None);
        let known = api(None, Some("d"));
        known
            .dataset_location
            .set(Some("europe-west2".into()))
            .unwrap();
        assert_eq!(known.fetch_location().as_deref(), Some("europe-west2"));
    }

    #[test]
    fn job_ids_are_unique_and_within_bigquerys_charset() {
        let ids: Vec<String> = (0..50).map(|_| new_job_id()).collect();
        let distinct: std::collections::HashSet<&String> = ids.iter().collect();
        assert_eq!(distinct.len(), ids.len(), "{ids:?}");
        for id in &ids {
            assert!(id.starts_with("rivet_"), "{id}");
            assert!(
                id.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
                "{id}"
            );
        }
    }

    #[test]
    fn an_insert_repeat_reads_409_as_the_job_already_landed() {
        assert_eq!(insert_outcome(409), InsertOutcome::AlreadyExists);
        assert_eq!(insert_outcome(200), InsertOutcome::Answered);
        assert_eq!(insert_outcome(400), InsertOutcome::Answered);
        assert_eq!(insert_outcome(403), InsertOutcome::Answered);
        assert_eq!(insert_outcome(429), InsertOutcome::Transient);
        assert_eq!(insert_outcome(503), InsertOutcome::Transient);
    }

    /// Polling a non-US job by id alone 404s, so the location the insert RETURNED has to survive into the JobRef.
    #[test]
    fn job_reference_keeps_the_location_the_insert_returned() {
        let job = json!({"jobReference": {
            "projectId": "rivet-data-tool", "jobId": "job_abc", "location": "EU"
        }});
        assert_eq!(
            parse_job_reference(&job, "other").unwrap(),
            JobRef {
                project: "rivet-data-tool".into(),
                job_id: "job_abc".into(),
                location: Some("EU".into()),
            }
        );
    }

    #[test]
    fn job_reference_falls_back_to_the_requesting_project_and_errors_without_an_id() {
        let job = json!({"jobReference": {"jobId": "job_abc"}});
        let r = parse_job_reference(&job, "fallback-proj").unwrap();
        assert_eq!(r.project, "fallback-proj");
        assert_eq!(r.location, None);
        assert!(parse_job_reference(&json!({"status": {"state": "DONE"}}), "p").is_err());
    }

    #[test]
    fn a_running_job_is_not_terminal() {
        assert_eq!(
            job_outcome(&json!({"status": {"state": "RUNNING"}})),
            JobOutcome::Running
        );
        assert_eq!(
            job_outcome(&json!({"status": {"state": "PENDING"}})),
            JobOutcome::Running
        );
        assert_eq!(job_outcome(&json!({})), JobOutcome::Running);
    }

    #[test]
    fn a_done_job_without_an_error_result_succeeds() {
        assert_eq!(
            job_outcome(&json!({"status": {"state": "DONE"}})),
            JobOutcome::Done
        );
    }

    /// THE verdict test.
    #[test]
    fn error_result_fails_the_job_but_a_bare_errors_list_does_not() {
        let failed = json!({"status": {
            "state": "DONE",
            "errorResult": {"reason": "notFound", "message": "Not found: Table p:d.t"},
            "errors": [{"reason": "notFound", "message": "Not found: Table p:d.t"}]
        }});
        assert_eq!(
            job_outcome(&failed),
            JobOutcome::Failed("Not found: Table p:d.t".into())
        );

        let warned = json!({"status": {
            "state": "DONE",
            "errors": [{"reason": "stopped", "message": "a non-fatal warning"}]
        }});
        assert_eq!(job_outcome(&warned), JobOutcome::Done);
    }

    /// A distinct `errors[]` entry ADDS detail; the old CLI path joined its two streams with " | " and this keeps that shape.
    #[test]
    fn distinct_error_messages_are_pipe_joined() {
        let job = json!({"status": {
            "state": "DONE",
            "errorResult": {"reason": "invalid", "message": "top level"},
            "errors": [
                {"message": "top level"},
                {"message": "the underlying cause"}
            ]
        }});
        assert_eq!(
            job_outcome(&job),
            JobOutcome::Failed("top level | the underlying cause".into())
        );
    }

    /// A failure with no message must not render as "failed: " — the reason code is the last informative thing left.
    #[test]
    fn a_messageless_failure_still_names_its_reason() {
        let job = json!({"status": {"state": "DONE", "errorResult": {"reason": "backendError"}}});
        assert_eq!(
            job_outcome(&job),
            JobOutcome::Failed("reason: backendError".into())
        );
    }

    /// HTTP-level rejections carry a different envelope than job failures.
    #[test]
    fn http_error_detail_reads_the_api_error_envelope() {
        let body = r#"{"error": {"code": 400,
            "message": "Label key \"BAD KEY\" has invalid characters.",
            "errors": [{"message": "Label key \"BAD KEY\" has invalid characters.",
                        "reason": "invalid"}],
            "status": "INVALID_ARGUMENT"}}"#;
        let d = api_error_detail(400, body);
        assert!(d.contains("HTTP 400"), "{d}");
        assert!(d.contains("Label key"), "{d}");
        assert_eq!(d.matches("Label key").count(), 1, "{d}");
    }

    /// A proxy / load balancer answers with HTML, not the API envelope.
    #[test]
    fn http_error_detail_falls_back_to_a_bounded_raw_body() {
        let d = api_error_detail(502, "<html>Bad Gateway</html>");
        assert!(d.contains("HTTP 502") && d.contains("Bad Gateway"), "{d}");
        assert_eq!(
            api_error_detail(503, "   "),
            "HTTP 503 (empty response body)"
        );
        let long = api_error_detail(500, &"x".repeat(2000));
        assert!(long.len() < 700 && long.ends_with('…'), "{}", long.len());
    }

    /// BigQuery renders every cell as a STRING, so the count arrives as `"42"`.
    #[test]
    fn scalar_count_parses_the_string_cell() {
        let r = json!({"rows": [{"f": [{"v": "42"}]}], "totalRows": "1"});
        assert_eq!(parse_scalar_u64(&r).unwrap(), 42);
        assert_eq!(
            parse_scalar_u64(&json!({"rows": [{"f": [{"v": "0"}]}]})).unwrap(),
            0
        );
    }

    /// A reply with no rows means the query did not produce one — that must be an ERROR, never a silent 0.
    #[test]
    fn scalar_count_refuses_to_invent_a_zero() {
        assert!(parse_scalar_u64(&json!({"totalRows": "0"})).is_err());
        assert!(parse_scalar_u64(&json!({"rows": []})).is_err());
        assert!(parse_scalar_u64(&json!({"rows": [{"f": []}]})).is_err());
        assert!(parse_scalar_u64(&json!({"rows": [{"f": [{"v": "abc"}]}]})).is_err());
        assert!(parse_scalar_u64(&json!({"rows": [{"f": [{"v": null}]}]})).is_err());
    }

    /// The full precedence truth table.
    #[test]
    fn an_explicit_token_wins_but_a_blank_one_falls_through_to_adc() {
        let pick = |given: Option<&str>, has_adc: bool| match choose_token_source(
            given,
            has_adc.then_some("adc"),
        ) {
            TokenChoice::Static(token) => token.expose().to_string(),
            TokenChoice::Adc(adc) => adc.to_string(),
            TokenChoice::GcloudCli => "gcloud".to_string(),
        };
        assert_eq!(pick(Some("ya29.x"), true), "ya29.x");
        assert_eq!(pick(Some("ya29.x"), false), "ya29.x");
        assert_eq!(pick(Some(""), true), "adc");
        assert_eq!(pick(Some("   "), true), "adc");
        assert_eq!(pick(None, true), "adc");
        assert_eq!(pick(None, false), "gcloud");
        assert_eq!(pick(Some(""), false), "gcloud");
    }

    /// The first try is immediate; every retry waits.
    #[test]
    fn only_a_retry_backs_off_never_the_first_try() {
        assert!(!should_back_off(0), "the first request waits for nothing");
        for attempt in 1..=MAX_TRANSIENT_RETRIES {
            assert!(should_back_off(attempt), "retry {attempt} must back off");
        }
    }

    /// A table is a TABLE; a view, an absent `type`, and an unexpected one are not.
    #[test]
    fn only_a_table_resource_is_a_table() {
        assert!(is_table(&json!({"type": "TABLE"})));
        assert!(!is_table(&json!({"type": "VIEW"})));
        assert!(!is_table(&json!({"type": "MATERIALIZED_VIEW"})));
        assert!(!is_table(&json!({"type": "EXTERNAL"})));
        assert!(!is_table(&json!({})));
        assert!(!is_table(&json!({"type": 1})));
    }

    /// A job that never finishes ends the WAIT, not the process.
    #[test]
    fn a_job_that_never_finishes_ends_the_wait_with_a_typed_timeout() {
        let listener = crate::test_stub::bind();
        let addr = listener.local_addr().expect("the stub's address");
        std::thread::spawn(move || {
            use std::io::{Read, Write};
            while let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 8192];
                let _ = stream.read(&mut buf);
                let body = r#"{"status":{"state":"RUNNING"}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let api = BigQueryApi {
            project: "p".into(),
            location: None,
            dataset: None,
            dataset_location: std::sync::OnceLock::new(),
            endpoint: format!("http://{addr}"),
            http: crate::http::test_client(),
            auth: Auth::Static(Secret::new("t")),
            journal: Default::default(),
        };
        let job_ref = JobRef {
            project: "p".into(),
            job_id: "never_finishes".into(),
            location: None,
        };

        let budget = Duration::from_millis(300);
        let started = std::time::Instant::now();
        let err = await_job(&api, &job_ref, budget)
            .expect_err("a job that never reports DONE must not return Ok");
        let waited = started.elapsed();
        assert!(
            err.downcast_ref::<crate::load::JobWaitTimeout>().is_some(),
            "the wait must end with the TYPED marker `classify_error` reads as \
             permanent — a bare message would be retried, spending the budget \
             again: {err:#}"
        );
        assert!(
            waited >= budget,
            "the budget must actually be spent before giving up, not merely \
             reported: gave up after {waited:?} of a {budget:?} budget"
        );
        assert!(
            waited < crate::test_budget::ceiling(Duration::from_secs(30)),
            "the budget must also BOUND the wait: {waited:?} for a {budget:?} budget"
        );
    }

    /// Retrying a 4xx repeats a decision BigQuery already made.
    #[test]
    fn only_rate_limits_and_server_faults_are_transient() {
        for code in [429, 500, 502, 503, 504] {
            assert!(is_transient_status(code), "{code} should retry");
        }
        for code in [200, 400, 401, 403, 404, 409] {
            assert!(!is_transient_status(code), "{code} must not retry");
        }
    }

    #[test]
    fn location_query_is_empty_when_unset() {
        assert_eq!(location_query(Some("EU")), "?location=EU");
        assert_eq!(location_query(None), "");
    }

    /// The `getQueryResults` URL must keep `maxResults` parseable whether or not a location is present.
    #[test]
    fn query_results_url_always_opens_a_query_string() {
        let api = BigQueryApi {
            project: "p".into(),
            location: None,
            dataset: None,
            dataset_location: std::sync::OnceLock::new(),
            endpoint: "https://e".into(),
            http: crate::http::test_client(),
            auth: Auth::Static(Secret::new("t")),
            journal: Default::default(),
        };
        let with_loc = api.query_results_url(&JobRef {
            project: "p".into(),
            job_id: "j".into(),
            location: Some("EU".into()),
        });
        assert_eq!(
            with_loc,
            "https://e/bigquery/v2/projects/p/queries/j?location=EU&maxResults=1"
        );
        let without = api.query_results_url(&JobRef {
            project: "p".into(),
            job_id: "j".into(),
            location: None,
        });
        assert_eq!(
            without,
            "https://e/bigquery/v2/projects/p/queries/j?&maxResults=1"
        );
    }

    #[test]
    fn job_url_addresses_the_jobs_get_endpoint() {
        let api = BigQueryApi {
            project: "p".into(),
            location: None,
            dataset: None,
            dataset_location: std::sync::OnceLock::new(),
            endpoint: "https://e".into(),
            http: crate::http::test_client(),
            auth: Auth::Static(Secret::new("t")),
            journal: Default::default(),
        };
        let url = api.job_url(&JobRef {
            project: "other".into(),
            job_id: "j".into(),
            location: Some("EU".into()),
        });
        assert_eq!(
            url,
            "https://e/bigquery/v2/projects/other/jobs/j?location=EU"
        );
    }

    /// SecOps: the client is reachable from a `Debug`-derived loader, so its rendering must never contain a bearer token.
    #[test]
    fn debug_never_renders_the_token() {
        let api = BigQueryApi {
            project: "p".into(),
            location: Some("EU".into()),
            dataset: None,
            dataset_location: std::sync::OnceLock::new(),
            endpoint: DEFAULT_ENDPOINT.into(),
            http: crate::http::test_client(),
            auth: Auth::Static(Secret::new("ya29.SECRET-TOKEN")),
            journal: Default::default(),
        };
        let rendered = format!("{api:?}");
        assert!(!rendered.contains("SECRET"), "{rendered}");
        assert!(rendered.contains("EU"), "{rendered}");
    }

    /// A job still running at the first poll is asked again under a budget it has not spent, and its id is the answer.
    #[test]
    fn a_job_running_at_the_first_poll_is_waited_for() {
        use stand::{Stand, json};
        let stand = Stand::start(|_, earlier| match earlier {
            0 => json(200, r#"{"status":{"state":"RUNNING"}}"#),
            _ => json(200, r#"{"status":{"state":"DONE"}}"#),
        });
        let job_ref = JobRef {
            project: "p".into(),
            job_id: "slow".into(),
            location: None,
        };
        let done = await_job(&stand.api(), &job_ref, Duration::from_secs(3600));
        assert_eq!(done.unwrap(), "slow");
        assert_eq!(stand.seen().len(), 2);
    }

    /// Wait for a job to end within `budget`, its failure read from its resource.
    fn await_job(api: &BigQueryApi, job_ref: &JobRef, budget: Duration) -> Result<String> {
        let job = api.await_terminal(job_ref, budget)?;
        match job_outcome(&job) {
            JobOutcome::Failed(detail) => Err(job_failed(&job_ref.job_id, &detail, &job)),
            JobOutcome::Done | JobOutcome::Running => Ok(job_ref.job_id.clone()),
        }
    }

    /// A job that outlasts its wait is cancelled in its own location, and the answer says what became of it.
    #[test]
    fn a_job_that_outlasts_its_wait_is_cancelled() {
        use stand::{Stand, json};
        let ends = |cancel: (u16, &'static str), after: &'static str| {
            let stand = Stand::start(move |seen, earlier| match seen.method.as_str() {
                "POST" => json(cancel.0, cancel.1),
                _ if earlier == 0 => json(200, r#"{"status":{"state":"RUNNING"}}"#),
                _ => json(200, after),
            });
            let job_ref = JobRef {
                project: "other".into(),
                job_id: "slow".into(),
                location: Some("EU".into()),
            };
            let out = await_job(&stand.api(), &job_ref, Duration::ZERO);
            let posted: Vec<String> = stand
                .seen()
                .iter()
                .filter(|r| r.method == "POST")
                .map(|r| format!("{}?{}", r.path, r.query))
                .collect();
            (out, posted)
        };
        let asked = ["/bigquery/v2/projects/other/jobs/slow/cancel?location=EU"];
        let stopped = r#"{"status":{"state":"DONE","errorResult":{"reason":"stopped","message":"Job execution was cancelled"}}}"#;
        let waited = |out: Result<String>| {
            let e = out.expect_err("the wait ran out");
            assert!(e.is::<crate::load::JobWaitTimeout>(), "{e:#}");
            format!("{e:#}")
        };

        let (out, posted) = ends((200, "{}"), stopped);
        assert_eq!(posted, asked);
        let said = waited(out);
        assert!(said.contains("so rivet cancelled it"), "{said}");

        let (out, _) = ends((200, "{}"), r#"{"status":{"state":"DONE"}}"#);
        assert_eq!(out.unwrap(), "slow", "it ended before the cancellation");

        let invalid =
            r#"{"status":{"state":"DONE","errorResult":{"reason":"invalid","message":"bad row"}}}"#;
        let failed = ends((200, "{}"), invalid).0.unwrap_err();
        assert!(!failed.is::<crate::load::JobWaitTimeout>(), "{failed:#}");
        assert!(format!("{failed:#}").contains("bad row"), "{failed:#}");

        let said = waited(ends((200, "{}"), r#"{"status":{"state":"RUNNING"}}"#).0);
        assert!(said.contains("may still be RUNNING"), "{said}");
        let refused = r#"{"error":{"message":"Access Denied: no bigquery.jobs.update"}}"#;
        let said = waited(ends((403, refused), stopped).0);
        assert!(said.contains("may still be RUNNING"), "{said}");
        assert!(said.contains("no bigquery.jobs.update"), "{said}");
    }

    /// The four hours one job may be polled for.
    #[test]
    fn a_job_is_polled_for_four_hours_at_most() {
        assert_eq!(JOB_POLL_DEADLINE, Duration::from_secs(14_400));
    }

    /// A resource is read as it is answered: a table with its row count, a view as no table, a missing name as none, and a transient answer is asked again.
    #[test]
    fn a_get_reads_the_resource_and_tells_a_missing_name_from_a_failing_server() {
        use stand::{Stand, json};
        let stand = Stand::start(
            |seen, nth| match (seen.method.as_str(), seen.path.as_str()) {
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/t") => {
                    json(200, r#"{"type":"TABLE","numRows":"42"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/v") => {
                    json(200, r#"{"type":"VIEW","numRows":"0"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/bare") => {
                    json(200, r#"{"type":"TABLE"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/text") => {
                    json(200, r#"{"type":"TABLE","numRows":"many"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/flaky") if nth == 0 => {
                    json(503, "{}")
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/flaky") => {
                    json(200, r#"{"type":"TABLE","numRows":"7"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/denied") => json(
                    403,
                    r#"{"error":{"message":"Access Denied: Table p:d.denied"}}"#,
                ),
                ("GET", "/bigquery/v2/projects/p/datasets/d") => {
                    json(200, r#"{"location":"europe-west2"}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/t/rowAccessPolicies") => {
                    json(200, r#"{"rowAccessPolicies":[{"a":1},{"a":2}]}"#)
                }
                ("GET", "/bigquery/v2/projects/p/datasets/d/tables/v/rowAccessPolicies") => {
                    json(200, "{}")
                }
                _ => json(404, r#"{"error":{"message":"Not found"}}"#),
            },
        );
        let api = stand.api();
        assert_eq!(
            api.table_metadata("d", "t").unwrap().unwrap()["numRows"],
            "42"
        );
        assert_eq!(api.table_num_rows("d", "t").unwrap(), Some(42));
        assert_eq!(
            api.table_metadata("d", "v").unwrap(),
            None,
            "a view is no table"
        );
        assert_eq!(api.table_num_rows("d", "v").unwrap(), None);
        assert_eq!(api.table_metadata("d", "absent").unwrap(), None);
        assert_eq!(api.table_num_rows("d", "absent").unwrap(), None);
        let err = |r: Result<Option<u64>>| format!("{:#}", r.unwrap_err());
        assert!(err(api.table_num_rows("d", "bare")).contains("no numRows"));
        assert!(err(api.table_num_rows("d", "text")).contains("non-numeric numRows: many"));
        let denied = err(api.table_num_rows("d", "denied"));
        assert!(
            denied.contains("tables.get failed") && denied.contains("Access Denied"),
            "{denied}"
        );
        assert_eq!(
            api.table_num_rows("d", "flaky").unwrap(),
            Some(7),
            "a 503 is asked again"
        );
        assert_eq!(stand.asked("/tables/flaky"), 2);
        assert_eq!(
            api.read_dataset_location("d").unwrap().as_deref(),
            Some("europe-west2")
        );
        assert_eq!(api.read_dataset_location("absent").unwrap(), None);
        assert_eq!(api.row_policies().count("d", "t").unwrap(), 2);
        assert_eq!(api.row_policies().count("d", "v").unwrap(), 0);
        assert_eq!(api.row_policies().count("d", "absent").unwrap(), 0);
        assert!(
            stand
                .seen()
                .iter()
                .all(|r| r.authorization == "Bearer stand-token"),
            "every request carries the token"
        );
    }

    /// Every page of the policies is read with each policy's grantees; a refusal of the credential is told apart from a quota's.
    #[test]
    fn row_access_policies_are_read_whole_or_named_as_denied() {
        use stand::{Stand, json};
        const AT: &str = "/bigquery/v2/projects/p/datasets/d/tables/";
        let stand = Stand::start(|seen, _| {
            let policy = |id: &str| {
                format!(
                    r#"{{"rowAccessPolicyReference":{{"policyId":"{id}"}},"filterPredicate":"x = 1"}}"#
                )
            };
            let page = |id: &str, next: &str| {
                json(
                    200,
                    &format!(r#"{{"rowAccessPolicies":[{}]{next}}}"#, policy(id)),
                )
            };
            let refused = |reason: &str| {
                json(
                    403,
                    &format!(
                        r#"{{"error":{{"message":"no","errors":[{{"reason":"{reason}"}}]}}}}"#
                    ),
                )
            };
            match seen.path.strip_prefix(AT).unwrap_or_default() {
                "t/rowAccessPolicies" if seen.query == "pageToken=n2" => page("b", ""),
                "t/rowAccessPolicies" => page("a", r#","nextPageToken":"n2""#),
                "t/rowAccessPolicies/a:getIamPolicy" => {
                    json(200, r#"{"bindings":[{"members":["user:u","group:g"]}]}"#)
                }
                "members/rowAccessPolicies" => page("a", ""),
                "bare/rowAccessPolicies" => json(200, r#"{"rowAccessPolicies":[{"a":1}]}"#),
                "denied/rowAccessPolicies" | "members/rowAccessPolicies/a:getIamPolicy" => {
                    refused("accessDenied")
                }
                "quota/rowAccessPolicies" => refused("quotaExceeded"),
                "busy/rowAccessPolicies" => refused("rateLimitExceeded"),
                _ => json(200, "{}"),
            }
        });
        let api = stand.api();
        let policy = |id: &str, members: &[&str]| RowPolicy {
            id: id.into(),
            filter: "x = 1".into(),
            members: members.iter().map(|m| m.to_string()).collect(),
        };
        assert_eq!(
            api.row_policies().read("d", "t").unwrap(),
            RowPolicies::Read(vec![policy("a", &["user:u", "group:g"]), policy("b", &[])])
        );
        assert_eq!(
            api.row_policies().read("d", "none").unwrap(),
            RowPolicies::Read(vec![])
        );
        for (table, call) in [("denied", "list"), ("members", "getIamPolicy")] {
            let RowPolicies::Denied(said) = api.row_policies().read("d", table).unwrap() else {
                panic!("{table} is denied");
            };
            assert!(
                said.starts_with(&format!("rowAccessPolicies.{call}: ")),
                "{said}"
            );
        }
        for (table, why) in [("quota", "quotaExceeded"), ("bare", "without its name")] {
            let said = format!("{:#}", api.row_policies().read("d", table).unwrap_err());
            assert!(said.contains(why) || said.contains("HTTP 403"), "{said}");
        }
        for (table, want) in [
            ("quota", (Some("RIVET_LOAD_WAREHOUSE_ACCESS_DENIED"), 1)),
            ("busy", (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2)),
        ] {
            let e = api.row_policies().read("d", table).unwrap_err();
            assert_eq!(code_and_exit(&e), want, "{table}: {e:#}");
        }
    }

    /// A job runs under the id the client chose.
    #[test]
    fn a_job_is_inserted_under_the_clients_id_and_read_back() {
        use stand::{Stand, json};
        let done = |seen: &stand::Seen| {
            let id = seen.body["jobReference"]["jobId"]
                .as_str()
                .unwrap_or("none")
                .to_string();
            json(
                200,
                &format!(
                    r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE"}}}}"#
                ),
            )
        };
        let stand = Stand::start(move |seen, _| {
            let sql = seen.body["configuration"]["query"]["query"]
                .as_str()
                .unwrap_or("");
            match (seen.method.as_str(), seen.path.as_str()) {
                ("POST", "/bigquery/v2/projects/p/jobs") if sql.contains("BROKEN") => {
                    let id = seen.body["jobReference"]["jobId"]
                        .as_str()
                        .unwrap_or("none");
                    json(
                        200,
                        &format!(
                            r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE","errorResult":{{"message":"Syntax error at [1:1]"}}}}}}"#
                        ),
                    )
                }
                ("POST", "/bigquery/v2/projects/p/jobs") if sql.contains("LANDED") => {
                    json(409, r#"{"error":{"message":"Already Exists"}}"#)
                }
                ("POST", "/bigquery/v2/projects/p/jobs") => done(seen),
                ("PATCH", "/bigquery/v2/projects/p/datasets/d/tables/t") => {
                    json(200, r#"{"clustering":{"fields":["a"]}}"#)
                }
                ("GET", path) if path.starts_with("/bigquery/v2/projects/p/queries/") => {
                    json(200, r#"{"rows":[{"f":[{"v":"7"}]}]}"#)
                }
                ("GET", path) if path.starts_with("/bigquery/v2/projects/p/jobs/") => {
                    let id = path.rsplit('/').next().unwrap_or("none");
                    json(
                        200,
                        &format!(
                            r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE"}}}}"#
                        ),
                    )
                }
                _ => json(404, "{}"),
            }
        });
        let api = stand.api();
        let sent_id = |n: usize| {
            stand.seen()[n].body["jobReference"]["jobId"]
                .as_str()
                .unwrap()
                .to_string()
        };

        let job = api.run_query("SELECT 1", &labels()).unwrap();
        assert!(job.starts_with("rivet_") && job == sent_id(0), "{job}");
        assert_eq!(
            stand.seen()[0].body["configuration"]["query"]["query"],
            "SELECT 1"
        );

        assert_eq!(
            api.run_query_scalar("SELECT COUNT(*) FROM t", &labels())
                .unwrap(),
            7
        );
        assert_eq!(stand.asked("/queries/"), 1);

        let copied = api.copy_append("d", "src", "dst", &labels()).unwrap();
        let copy = stand
            .seen()
            .iter()
            .rev()
            .find(|r| r.method == "POST")
            .unwrap()
            .body
            .clone();
        assert_eq!(copied, copy["jobReference"]["jobId"].as_str().unwrap());
        assert_eq!(
            copy["configuration"]["copy"]["destinationTable"]["tableId"],
            "dst"
        );
        assert_eq!(
            copy["configuration"]["copy"]["writeDisposition"],
            "WRITE_APPEND"
        );

        let broken = format!("{:#}", api.run_query("BROKEN", &labels()).unwrap_err());
        assert!(broken.contains("Syntax error at [1:1]"), "{broken}");

        let posts = stand.asked("/jobs");
        let landed = api.run_query("SELECT 'LANDED'", &labels()).unwrap();
        assert_eq!(
            stand.asked("/jobs") - posts,
            2,
            "one insert answered 409, then one fetch of that job"
        );
        assert!(
            stand
                .seen()
                .iter()
                .any(|r| r.method == "GET" && r.path.ends_with(&landed))
        );

        let patched = api
            .patch_table(
                "d",
                "t",
                &serde_json::json!({"clustering": {"fields": ["a"]}}),
            )
            .unwrap();
        assert_eq!(patched["clustering"]["fields"][0], "a");
        let patch = stand
            .seen()
            .into_iter()
            .find(|r| r.method == "PATCH")
            .unwrap();
        assert_eq!(patch.body["clustering"]["fields"][0], "a");
    }

    /// What BigQuery answers decides the code: a refused credential, a missing permission, a missing job, a failed job, a transient reply and an answer rivet cannot read.
    #[test]
    fn each_bigquery_answer_carries_its_code() {
        use stand::{Stand, json};
        let stand = Stand::start(|seen, _| match (seen.method.as_str(), seen.path.as_str()) {
            ("GET", "/bigquery/v2/projects/p/datasets/d/tables/expired") => json(
                401,
                r#"{"error":{"message":"Request had invalid authentication credentials"}}"#,
            ),
            ("GET", "/bigquery/v2/projects/p/datasets/d/tables/denied") => json(
                403,
                r#"{"error":{"message":"Access Denied: Table p:d.denied"}}"#,
            ),
            ("POST", "/bigquery/v2/projects/p/jobs") => {
                let id = seen.body["jobReference"]["jobId"]
                    .as_str()
                    .unwrap_or("none");
                json(
                    200,
                    &format!(
                        r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE","errorResult":{{"message":"Syntax error"}}}}}}"#
                    ),
                )
            }
            _ => json(404, r#"{"error":{"message":"Not found: Job p:gone"}}"#),
        });
        let api = stand.api();
        let code = |e: anyhow::Error| crate::error::error_code(&e);
        assert_eq!(
            code(api.table_metadata("d", "expired").unwrap_err()),
            Some("RIVET_LOAD_WAREHOUSE_AUTH_FAILED")
        );
        assert_eq!(
            code(api.table_metadata("d", "denied").unwrap_err()),
            Some("RIVET_LOAD_WAREHOUSE_ACCESS_DENIED")
        );
        let gone = JobRef {
            project: "p".into(),
            job_id: "gone".into(),
            location: None,
        };
        assert_eq!(
            code(await_job(&api, &gone, Duration::from_secs(60)).unwrap_err()),
            Some("RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND")
        );
        let failed = api
            .run_query("SELECT BROKEN", &BTreeMap::new())
            .unwrap_err();
        assert_eq!(code(failed), Some("RIVET_LOAD_WAREHOUSE_REJECTED"));
        assert_eq!(
            code(transient_reply(503)),
            Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE")
        );
        let unreadable =
            parse_scalar_u64(&serde_json::json!({ "rows": [{ "f": [{ "v": true }] }] }));
        let e = unreadable.unwrap_err();
        assert_eq!(
            (code_and_exit(&e)),
            (Some("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE"), 6)
        );
    }

    fn code_and_exit(e: &anyhow::Error) -> (Option<&'static str>, i32) {
        (crate::error::error_code(e), crate::error::classify_exit(e))
    }

    /// A stand whose every job ends in `errorResult`.
    fn failing_jobs(message: &'static str) -> stand::Stand {
        use stand::{Stand, json};
        let reasons = std::sync::Mutex::new(std::collections::HashMap::<String, String>::new());
        let job = move |id: &str, reason: &str, done: bool| {
            let reason = match reason {
                "-" => String::new(),
                r => format!(r#""reason":"{r}","#),
            };
            let status = match done {
                true => {
                    format!(r#"{{"state":"DONE","errorResult":{{{reason}"message":"{message}"}}}}"#)
                }
                false => r#"{"state":"RUNNING"}"#.to_string(),
            };
            json(
                200,
                &format!(
                    r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{status}}}"#
                ),
            )
        };
        Stand::start(move |seen, _| {
            if let Some(id) = seen.path.strip_prefix("/bigquery/v2/projects/p/jobs/") {
                let reason = reasons.lock().unwrap().get(id).cloned().unwrap_or_default();
                return job(id, &reason, true);
            }
            let id = seen.body["jobReference"]["jobId"]
                .as_str()
                .unwrap_or("none");
            let configuration = &seen.body["configuration"];
            let statement = configuration["query"]["query"]
                .as_str()
                .or(configuration["copy"]["destinationTable"]["tableId"].as_str())
                .unwrap_or("later:-");
            let (mode, reason) = statement.split_once(':').unwrap_or(("now", "-"));
            reasons.lock().unwrap().insert(id.into(), reason.into());
            job(id, reason, mode == "now")
        })
    }

    /// Every way a job is run, each with the job ending at the insert and after a poll.
    fn each_job_failing(
        stand: &stand::Stand,
        statement: &str,
    ) -> Vec<(&'static str, anyhow::Error)> {
        let api = stand.api();
        let mut failures = Vec::new();
        for mode in ["now", "later"] {
            let sql = format!("{mode}:{statement}");
            failures.push(("run_query", api.run_query(&sql, &labels()).unwrap_err()));
            failures.push((
                "run_query_scalar",
                api.run_query_scalar(&sql, &labels()).unwrap_err(),
            ));
            failures.push((
                "run_query_first_row",
                api.run_query_first_row(&sql, &labels()).unwrap_err(),
            ));
            failures.push((
                "copy_append",
                api.copy_append("d", "src", &sql, &labels()).unwrap_err(),
            ));
        }
        failures
    }

    /// A job BigQuery documents as retryable (`errorResult.reason`) is unavailable and exits 2, whichever way it was run.
    #[test]
    fn a_job_failed_with_a_transient_reason_is_unavailable_and_retryable() {
        let message = "Error encountered during execution. Retrying may solve the problem.";
        let stand = failing_jobs(message);
        for reason in [
            "backendError",
            "internalError",
            "jobBackendError",
            "jobInternalError",
            "rateLimitExceeded",
            "jobRateLimitExceeded",
        ] {
            for (via, e) in each_job_failing(&stand, reason) {
                assert_eq!(
                    code_and_exit(&e),
                    (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2),
                    "{reason} via {via}: {e:#}"
                );
                let text = format!("{e:#}");
                assert!(
                    text.contains("rivet_") && text.contains(message) && text.contains(reason),
                    "{reason} via {via}: {text}"
                );
            }
        }
    }

    /// Next to a transient reason: a rejection keeps BigQuery's words exactly, only `errorResult.reason` is read (not `errors[]`), and no word of a rejection makes it retryable.
    #[test]
    fn the_neighbours_of_a_transient_reason_keep_their_verdict() {
        let message = "Error encountered during execution. Retrying may solve the problem.";
        let stand = failing_jobs(message);
        let api = stand.api();
        let e = api.run_query("now:invalidQuery", &labels()).unwrap_err();
        let job = stand.seen()[0].body["jobReference"]["jobId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            format!("{e:#}"),
            format!("BigQuery job {job} failed: {message}")
        );

        let other_reason_in_the_list = serde_json::json!({"status": {
            "state": "DONE",
            "errorResult": {"reason": "invalidQuery", "message": "Syntax error"},
            "errors": [{"reason": "backendError", "message": "Syntax error"}]
        }});
        assert_eq!(
            code_and_exit(&job_failed("j", "Syntax error", &other_reason_in_the_list)),
            (Some("RIVET_LOAD_WAREHOUSE_REJECTED"), 1)
        );

        let timed_out = failing_jobs("Operation timed out after 6.0 hours");
        let e = timed_out
            .api()
            .run_query("now:timeout", &labels())
            .unwrap_err();
        assert_eq!(
            code_and_exit(&e),
            (Some("RIVET_LOAD_WAREHOUSE_REJECTED"), 1),
            "{e:#}"
        );
    }

    /// A transient HTTP answer that outlasts the retries is unavailable and exits 2, on the insert and on the poll.
    #[test]
    fn a_transient_http_reply_that_outlasts_the_retries_exits_retryable() {
        use stand::{Stand, json};
        let stand = Stand::start(|seen, _| match seen.method.as_str() {
            "POST" => json(503, r#"{"error":{"message":"The service is unavailable"}}"#),
            _ => json(500, r#"{"error":{"message":"Internal error"}}"#),
        });
        let api = stand.api();
        let inserted = api.run_query("SELECT 1", &labels()).unwrap_err();
        assert_eq!(
            code_and_exit(&inserted),
            (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2),
            "{inserted:#}"
        );
        let polled = api.table_metadata("d", "t").unwrap_err();
        assert_eq!(
            code_and_exit(&polled),
            (Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"), 2),
            "{polled:#}"
        );
    }

    /// Every other reason, and a failure with none, stays a rejection that exits 1.
    #[test]
    fn a_job_failed_with_any_other_reason_stays_rejected() {
        let stand =
            failing_jobs("Error encountered during execution. Retrying may solve the problem.");
        for reason in [
            "invalidQuery",
            "invalid",
            "quotaExceeded",
            "resourcesExceeded",
            "accessDenied",
            "notFound",
            "duplicate",
            "stopped",
            "BACKENDERROR",
            "-",
        ] {
            for (via, e) in each_job_failing(&stand, reason) {
                assert_eq!(
                    code_and_exit(&e),
                    (Some("RIVET_LOAD_WAREHOUSE_REJECTED"), 1),
                    "{reason} via {via}: {e:#}"
                );
            }
        }
    }

    /// Every job the client finishes is journaled with what BigQuery reported of it.
    #[test]
    fn every_finished_job_is_journaled_with_what_bigquery_reported() {
        use crate::load::result::{DmlCounts, JobJournal, WarehouseJob};
        use stand::{Stand, json};
        let job = |id: &str, state: &str, statistics: &str| {
            json(
                200,
                &format!(
                    r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"{state}"}},"statistics":{statistics}}}"#
                ),
            )
        };
        let stand = Stand::start(move |seen, nth| {
            let sql = seen.body["configuration"]["query"]["query"]
                .as_str()
                .unwrap_or("");
            let id = seen.body["jobReference"]["jobId"]
                .as_str()
                .unwrap_or("none");
            match (seen.method.as_str(), seen.path.as_str()) {
                ("POST", _) if sql.contains("MERGE") => job(
                    id,
                    "DONE",
                    r#"{"query":{"totalBytesProcessed":"100","totalBytesBilled":"10485760","dmlStats":{"insertedRowCount":"2","updatedRowCount":"3"}}}"#,
                ),
                ("POST", _) if sql.contains("SCRIPT") => job(
                    id,
                    "DONE",
                    r#"{"numChildJobs":"3","query":{"statementType":"SCRIPT","totalBytesProcessed":"50","totalBytesBilled":"60"}}"#,
                ),
                ("POST", _) if sql.contains("BROKEN") => json(
                    200,
                    &format!(
                        r#"{{"jobReference":{{"projectId":"p","jobId":"{id}"}},"status":{{"state":"DONE","errorResult":{{"message":"no"}}}},"statistics":{{"query":{{"totalBytesBilled":"7"}}}}}}"#
                    ),
                ),
                ("POST", _) => job("slow", "RUNNING", "{}"),
                ("GET", "/bigquery/v2/projects/p/jobs") => match nth {
                    0 => json(
                        200,
                        r#"{"jobs":[{"statistics":{"query":{"dmlStats":{"insertedRowCount":"1","deletedRowCount":"4"}}}},{"statistics":{"query":{}}}],"nextPageToken":"t2"}"#,
                    ),
                    _ => json(
                        200,
                        r#"{"jobs":[{"statistics":{"query":{"dmlStats":{"updatedRowCount":"5"}}}}]}"#,
                    ),
                },
                ("GET", "/bigquery/v2/projects/p/jobs/slow") => job(
                    "slow",
                    "DONE",
                    r#"{"query":{"totalBytesProcessed":"9","totalBytesBilled":"0"}}"#,
                ),
                _ => json(404, "{}"),
            }
        });
        let journal = JobJournal::new(true);
        let api = stand.api().journaled(journal.clone());
        let merge = api.run_query("MERGE t", &labels()).unwrap();
        let script = api.run_query("SCRIPT", &labels()).unwrap();
        api.run_query("SELECT polled", &labels()).unwrap();
        api.run_query("BROKEN", &labels()).unwrap_err();
        let dml = |inserted, updated, deleted| {
            Some(DmlCounts {
                inserted,
                updated,
                deleted,
            })
        };
        let jobs = journal.jobs();
        assert_eq!(
            jobs[..3],
            [
                WarehouseJob {
                    id: merge,
                    bytes_processed: Some(100),
                    bytes_billed: Some(10_485_760),
                    dml: dml(2, 3, 0),
                },
                WarehouseJob {
                    id: script,
                    bytes_processed: Some(50),
                    bytes_billed: Some(60),
                    dml: dml(1, 5, 4),
                },
                WarehouseJob {
                    id: "slow".into(),
                    bytes_processed: Some(9),
                    bytes_billed: Some(0),
                    dml: None,
                },
            ]
        );
        assert_eq!(
            (jobs.len(), jobs[3].bytes_billed, jobs[3].bytes_processed),
            (4, Some(7), None),
            "a failed job is journaled too: it may have been billed"
        );
        assert_eq!(
            stand.asked("/jobs/slow"),
            1,
            "the poll's answer is the one journaled"
        );
    }

    /// A script whose children cannot be listed reports unknown DML, not zero, and its job still counts.
    #[test]
    fn a_script_whose_children_cannot_be_listed_reports_unknown_dml() {
        use crate::load::result::JobJournal;
        use stand::{Stand, json};
        let stand = Stand::start(move |seen, _| match seen.method.as_str() {
            "POST" => json(
                200,
                r#"{"jobReference":{"projectId":"p","jobId":"s1"},"status":{"state":"DONE"},"statistics":{"query":{"statementType":"SCRIPT","totalBytesBilled":"1"}}}"#,
            ),
            _ => json(403, r#"{"error":{"message":"Access Denied: jobs.list"}}"#),
        });
        let journal = JobJournal::new(true);
        stand
            .api()
            .journaled(journal.clone())
            .run_query("SCRIPT", &labels())
            .unwrap();
        let jobs = journal.jobs();
        assert_eq!(
            (jobs.len(), jobs[0].dml, jobs[0].bytes_billed),
            (1, None, Some(1))
        );
    }

    /// An empty `nextPageToken` ends the child list: it is not a page to ask for.
    #[test]
    fn an_empty_page_token_ends_the_child_list() {
        use crate::load::result::{DmlCounts, JobJournal};
        use stand::{Stand, json};
        let stand = Stand::start(move |seen, nth| match (seen.method.as_str(), nth) {
            ("POST", _) => json(
                200,
                r#"{"jobReference":{"projectId":"p","jobId":"s1"},"status":{"state":"DONE"},"statistics":{"query":{"statementType":"SCRIPT"}}}"#,
            ),
            (_, 0) => json(
                200,
                r#"{"jobs":[{"statistics":{"query":{"dmlStats":{"insertedRowCount":"1"}}}}],"nextPageToken":""}"#,
            ),
            _ => json(
                200,
                r#"{"jobs":[{"statistics":{"query":{"dmlStats":{"insertedRowCount":"100"}}}}]}"#,
            ),
        });
        let journal = JobJournal::new(true);
        stand
            .api()
            .journaled(journal.clone())
            .run_query("SCRIPT", &labels())
            .unwrap();
        assert_eq!(
            journal.jobs()[0].dml,
            Some(DmlCounts {
                inserted: 1,
                updated: 0,
                deleted: 0
            })
        );
        assert_eq!(stand.asked("/jobs"), 2, "one insert, one list page");
    }

    /// A `tables.patch` to a host that does not resolve is a reconnect retry, by the seam's marker.
    #[test]
    fn a_table_patch_to_an_unresolvable_host_is_a_reconnect_retry() {
        use crate::error::retry::{TRANSIENT_RECONNECT, classify_error};
        let mut api = stand::Stand::start(|_, _| stand::json(200, "{}")).api();
        api.endpoint = "http://rivet-no-such-host.invalid".into();
        let err = api
            .patch_table("d", "t", &serde_json::json!({}))
            .unwrap_err();
        assert_eq!(classify_error(&err), TRANSIENT_RECONNECT, "{err:#}");
        assert!(
            format!("{err:#}").contains("cannot resolve host `rivet-no-such-host.invalid`"),
            "{err:#}"
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_LOAD_WAREHOUSE_UNAVAILABLE"),
            "a warehouse API failure never carries the source's code: {err:#}"
        );
        assert_eq!(crate::error::classify_exit(&err), 2, "{err:#}");
    }
}

/// The BigQuery client a [`Stand`] answers, over the shared scripted HTTP stand.
#[cfg(any(test, feature = "testkit"))]
pub(crate) mod stand {
    use crate::bq_rest::{Auth, BigQueryApi};
    use crate::secret::Secret;
    pub use crate::test_stub::http::{Seen, Stand, json};

    /// The BigQuery client a stand answers.
    pub trait StandApi {
        /// A client of project `p` that talks to this stand with a fixed token.
        fn api(&self) -> BigQueryApi;
    }

    impl StandApi for Stand {
        fn api(&self) -> BigQueryApi {
            BigQueryApi {
                project: "p".into(),
                location: None,
                dataset: None,
                dataset_location: std::sync::OnceLock::new(),
                endpoint: self.endpoint().to_string(),
                http: crate::http::test_client(),
                auth: Auth::Static(Secret::new("stand-token")),
                journal: Default::default(),
            }
        }
    }
}
