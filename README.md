# MOM Compliance Agent — Cross-Meeting Conflict Detection with S3/SNS & Citations

An intelligent agent that stores Minutes of Meetings (MOM) from across a company, persists chat events in S3, receives notifications via SNS, and automatically detects when decisions from one meeting conflict with decisions from other meetings or departments. Extracted memories are enriched with citation metadata linking back to the S3 source.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Local Environment                             │
│                                                                  │
│   User Query ──► MOM Compliance Agent ──► Tool Calls            │
│   ◄── Agent Response (with citations)                           │
│                                                                  │
│   Tools:                                                         │
│   ├── ingest_meeting_minutes()  - Parse & store MOMs             │
│   ├── record_decision()         - Track decisions + impact areas │
│   ├── detect_conflicts()        - Cross-meeting conflict check   │
│   ├── capture_action_item()     - Track action items             │
│   ├── search_decisions()        - Search across all departments  │
│   └── get_compliance_summary()  - Company-wide compliance view   │
│                                                                  │
│   In-Memory Decision Ledger                                      │
│   ├── Fast cross-reference of decisions by impact area           │
│   └── Immediate conflict detection on ingestion                  │
│                                                                  │
│   MOMEpisodicMemoryHooks                                         │
│   ├── Retrieves past memories WITH citation info (S3 source)     │
│   └── Creates events → triggers self-managed pipeline            │
└──────────────────────┬──────────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                      AWS Cloud                                   │
│                                                                  │
│   ┌─────────────────────────────────────────────────────────┐   │
│   │  Self-Managed Memory Pipeline                            │   │
│   │                                                          │   │
│   │  Chat Event                                              │   │
│   │      │                                                   │   │
│   │      ▼                                                   │   │
│   │  ┌───────┐    ┌──────┐    ┌──────┐    ┌──────────────┐  │   │
│   │  │  S3   │───▶│ SNS  │───▶│ SQS  │───▶│   Lambda     │  │   │
│   │  │Bucket │    │Topic │    │Queue │    │  (Bedrock +  │  │   │
│   │  │       │    │      │    │      │    │  Citations)  │  │   │
│   │  └───────┘    └──────┘    └──────┘    └──────┬───────┘  │   │
│   │                                              │          │   │
│   │                                              ▼          │   │
│   │                                    ┌────────────────┐   │   │
│   │                                    │  AgentCore     │   │   │
│   │                                    │  Memory Store  │   │   │
│   │                                    │ (with citation │   │   │
│   │                                    │  metadata)     │   │   │
│   │                                    └────────────────┘   │   │
│   └─────────────────────────────────────────────────────────┘   │
│                                                                  │
│   AgentCore Self-Managed Memory                                  │
│   ├── Namespace: /compliance/actor/{id}/meetings/                │
│   │   • Extracted meeting decisions with citations               │
│   │   • Action items with S3 source links                       │
│   │   • Conflict detection results                               │
│   │                                                              │
│   └── Citation Metadata (per memory):                            │
│       • s3_uri — S3 path to raw chat payload                    │
│       • session_id, actor_id — origin identifiers               │
│       • extraction_job_id — Lambda processing job               │
│       • timestamps — start/end of conversation window           │
│                                                                  │
│   Amazon Bedrock LLMs                                            │
│   └── Claude Haiku 4.5 (extraction + conflict analysis)          │
└─────────────────────────────────────────────────────────────────┘
```

## What It Does

1. **Ingests MOMs** — parses meeting minutes from any department, extracting decisions and action items
2. **Stores chat events in S3** — raw interaction payloads are persisted in an S3 bucket for durable storage and citation tracking
3. **Sends notifications via SNS** — when enough events accumulate (message/token/idle triggers), SNS notifies the processing pipeline
4. **Extracts memories with citations** — Lambda function uses Bedrock to extract decisions/conflicts from S3 payloads, enriching each memory with citation metadata (S3 URI, session, job ID, timestamps)
5. **Detects Cross-Meeting Conflicts** — when a new MOM is ingested, all decisions are checked against existing decisions from other meetings/departments
6. **Provides Compliance Summaries** — company-wide view of all decisions, action items, and conflict status with traceable citations

## Citation Format

Each extracted memory includes both machine-readable metadata and human-readable citation text:

```
[Citation: Meeting decisions extracted from session compliance_20260401,
department company_001, source: s3://mom-compliance-payloads-123/...,
job: abc-123, timestamp: 1711929600]
```

**Structured metadata** stored per memory:
| Field | Description |
|-------|-------------|
| `source_type` | Always `mom_chat_event` |
| `session_id` | Session identifier |
| `actor_id` | Department/company identifier |
| `s3_uri` | S3 path to raw chat payload |
| `extraction_job_id` | Lambda processing job ID |
| `starting_timestamp` | Start of conversation window |
| `ending_timestamp` | End of conversation window |
| `memory_type` | `decision`, `action_item`, `conflict`, or `compliance_fact` |
| `department` | Department mentioned in the meeting |
| `impact_areas` | Budget, headcount, timeline, etc. |

## Conflict Types Detected

| Type | Example |
|------|---------| 
| **Budget Conflicts** | Finance freezes budget ↔ Engineering allocates $200K |
| **Headcount Conflicts** | Finance freezes hiring ↔ Sales plans to hire 5 reps |
| **Pricing Conflicts** | Finance caps discounts at 20% ↔ Sales offers 40% |
| **Travel Conflicts** | Finance cuts travel 30% ↔ HR books $120K offsite |
| **Strategic Conflicts** | Departments pulling in opposite directions |
| **Resource Conflicts** | Multiple departments claim same people/resources |

## Setup

### Prerequisites
- Python 3.9+
- AWS credentials configured (`aws configure`) with permissions for:
  - `bedrock-agentcore` (memory management)
  - `bedrock-runtime` (LLM invocation)
  - `s3` (bucket creation and object storage)
  - `sns` (topic creation and publishing)
  - `sqs` (queue creation and subscription)
  - `lambda` (function creation and management)
  - `iam` (role creation for AgentCore and Lambda)
  - `sts` (identity)

### Install
```bash
pip install -r requirements.txt
```

### Run
```bash
python mom-compliance-agent.py
```

Or use the script as a notebook (it uses `# %%` cell markers).

### AWS Resources Created

The script automatically creates and manages these AWS resources:

| Resource | Name/Prefix | Purpose |
|----------|-------------|---------|
| S3 Bucket | `mom-compliance-payloads-*` | Stores raw MOM chat event payloads (7-day lifecycle) |
| SNS Topic | `mom-compliance-notifications` | Receives memory extraction job notifications |
| SQS Queue | `mom-compliance-queue` | Buffers SNS messages for Lambda processing |
| Lambda Function | `mom-compliance-processor-*` | Extracts decisions from S3 payloads with citations |
| IAM Role | `MOMComplianceAgentCoreRole` | AgentCore → S3 + SNS access |
| IAM Role | `MOMComplianceLambdaRole` | Lambda → S3 + SQS + AgentCore + Bedrock access |
| Memory | `CompanyMOMComplianceMemory` | Self-managed memory with custom strategy |

## Demo Scenario

The script seeds the system with three conflicting meetings:

1. **Finance (March 15)** — budget freeze, 20% max discount, 30% travel cut
2. **Sales (March 17)** — 40% discount, hire 5 reps, $50K conference
3. **Engineering (March 18)** — hire 3 DevOps, spend $200K on GCP migration

Then tests the agent's ability to:
- Recall past Finance decisions from memory (with citations)
- Detect that Sales' 40% discount violates Finance's 20% cap
- Ingest a new HR meeting that creates *additional* conflicts
- Provide a full compliance summary with conflict alerts
- Recommend conflict resolutions with priority guidance

## Key Concepts

- **Self-Managed Strategy** — uses S3/SNS/SQS/Lambda pipeline instead of built-in episodic extraction
- **S3 Chat Event Storage** — raw meeting interactions persisted for durable citation tracking
- **SNS Notifications** — automatic pipeline triggering based on message/token/idle thresholds
- **Citation Metadata** — each extracted memory links back to its S3 source with structured metadata
- **Multi-Namespace Queries** — the agent queries multiple department namespaces for cross-meeting conflicts
- **Decision Ledger** — in-memory cache for fast conflict checking alongside self-managed memory

## Files

| File | Description |
|------|-------------|
| `mom-compliance-agent.py` | Main agent script with S3/SNS pipeline setup and hooks |
| `mom-compliance-agent.ipynb` | Jupyter notebook version |
| `lambda_function.py` | Lambda handler for memory extraction with citations |
| `aws_utils.py` | AWS infrastructure utilities (S3, SNS, SQS, Lambda, IAM) |
| `requirements.txt` | Python dependencies |

## Clean Up

The script includes automatic cleanup of all AWS resources:

```python
aws_utils.cleanup_resources()
```

This deletes: Memory resource, Lambda function, SQS queue, SNS topic, IAM roles, and S3 bucket (including all objects).

**Note**: This permanently deletes all extracted memories and stored payloads. Make sure to export any data you want to keep before cleanup.

**Cost Considerations**: This creates multiple AWS resources. The S3 bucket has a 7-day lifecycle policy. Clean up resources after testing to avoid ongoing charges.
