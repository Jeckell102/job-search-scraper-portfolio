# Sanitization and edition boundaries

**Purpose:** retain the engineering architecture and representative production Python source, not private records or deployment access.

- Source provenance: a verified, immutable source-controlled application snapshot from December 10, 2026. The original private checkout and Git history are not included. This is not a new qualified native release.
- Retained: shared provider and public-source parsing code; collection engine, SQLite schema, durable inbox, queue and synchronization logic, review orchestration, repair and release guard code, operational dashboard projections and renderer, and selected offline production regression tests.
- Replaced: private registry with a fictional mapping, internal company identifiers with consistent synthetic identifiers, private Google document/workbook IDs and hardcoded provider search credential with environment variables, personal title lists with sample policy files. Reference provider implementation may retain employer public names, URLs and board identifiers needed to explain adapter behavior; these are not private job records or a configured employer list.
- Excluded: live environment files, credentials, OAuth tokens, private job records, candidate resume/profile, live AI prompt, database and queue state, logs, captured real listings, host deployment configuration, private service endpoints, installed runtime and private repository history.
- Demonstration: uses fictional transport, employer names and identities; local output contains only demo state. The mock decision supplier is not a real AI model. The original source has native live admission mechanisms, but those are not enabled by this package.
- Production metrics: dated aggregate historical evidence only; no personal rows, source lists or workbook IDs.

The public installation is a technically representative offline edition. Live deployment, credential provisioning and repair-host execution are deliberately not part of its supported entry point. The original application's native release approval cannot be transferred to this edition.

## Reviewable provenance

The snapshot contained 312 application Python modules and eight dashboard Python modules. All of those module roles are retained in this edition (seven company-wrapper files use synthetic identifiers in their names); an additional sample-policy module and the demo runner are portfolio-only. Source-level sanitization altered selected identifier literals and configuration/qualification boundaries instead of substituting a new application. The code retains executable private-system algorithms while the supported offline entry point uses only synthetic inputs.

The source-repair registry contains one explicitly fictional example. The release-mapping, mapping-fact and qualification manifests contain no actual production entries. Native individual-company approvals and historical repair fingerprints do not convey authority to this edition. Representative public adapter endpoints may reveal the scope of implemented adapters; they are not a private configured company list or personal job selection.

## Pre-publication audit

The local review edition was scanned across its prospective Git tree, including source, synthetic fixtures, documentation, the environment example and screenshots. The scanner checks credential signatures, private resource identifiers, email addresses, embedded URL credentials, original-format private company identifiers, private network and filesystem markers, unexpected binary types, secret/state filenames and PNG metadata. Five matches were reviewed and classified as deliberate negative URL/network test inputs; no unresolved findings remained. The audit also reviewed long opaque literals for credential vs. public provider route/state or digest use, and the independent source review confirmed the classification. The four PNGs were visually reviewed/captured from synthetic pages and validated for allowed image metadata only.

Re-run the check from the repository root:

```bash
python scripts/audit_public.py
```

Pattern-based scanning is a safeguard, not a formal guarantee that arbitrary source cannot contain sensitive information. Review the candidate before publication, particularly retained public employer adapter endpoints. No production environment file, credential, database, log, private document, or native authorization was included.

## Independent engineering subsystem documentation

The architecture overview and fictional outcome examples describe the independent development coordinator, Jetson inference and experience library without publishing the live host implementation, live task records, model prompts, infrastructure details or learning database. Selected pure evidence hashing and local evidence-storage functions have been extracted into the public edition; the native task dispatcher, live learning retrieval and deployment services remain excluded. These examples are illustrative rather than executable production traces. See [engineering subsystem](ENGINEERING_SUBSYSTEM.md).
