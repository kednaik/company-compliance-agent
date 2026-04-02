#!/usr/bin/env python
# coding: utf-8

# In[1]:


"""
AgentCore Self-Managed Memory - MOM Compliance Agent with S3/SNS & Citations

This tutorial demonstrates how to build a Minutes of Meeting (MOM) compliance
agent using Strands agents integrated with AgentCore Self-Managed Memory.
The agent stores meeting minutes from across the company, remembers decisions
and action items, and automatically detects when new meeting decisions conflict
with previously recorded decisions from other meetings or departments.

Chat events are stored in S3, notifications are sent via SNS, and extracted
memories are enriched with citation metadata linking back to the S3 source.

Tutorial Details:
- Tutorial type: Self-Managed Memory with S3/SNS Pipeline & Citations
- Agent type: MOM Compliance Agent
- Agentic Framework: Strands Agents
- LLM model: Anthropic Claude Haiku 4.5
- Components: AgentCore Self-Managed Memory, S3, SNS, SQS, Lambda, Citations

You'll learn to:
- Set up S3/SNS/SQS/Lambda pipeline for self-managed memory extraction
- Store chat events in S3 and get notifications via SNS
- Insert extracted memories with citation metadata (S3 URI, job ID, timestamps)
- Create tools for ingesting MOMs and detecting cross-meeting conflicts
- Build memory hooks that retrieve past meeting context with source citations
- Detect contradictions between decisions made in different meetings/departments
"""


# ## Step 1: Install Dependencies and Setup

# In[2]:


get_ipython().system('pip install -qr requirements.txt')


# In[3]:


import json
import logging
import time
from datetime import datetime
from typing import Dict, List

import boto3
from botocore.exceptions import ClientError
from strands import Agent, tool
from strands.hooks import (
    AfterInvocationEvent,
    HookProvider,
    HookRegistry,
    MessageAddedEvent,
)

from bedrock_agentcore.memory import MemoryClient
from bedrock_agentcore.memory.constants import StrategyType
from aws_utils import AWSUtils

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("mom-compliance-agent")


# In[4]:


# Configuration
REGION = "us-west-2"
COMPANY_ID = "company_001"
SESSION_ID = f"compliance_{datetime.now().strftime('%Y%m%d%H%M%S')}"

# In-memory decision ledger for conflict tracking
# This keeps a local cache of key decisions for fast cross-referencing
decision_ledger: List[Dict] = []


# ## Step 2: Set Up S3/SNS/Lambda Pipeline and Create Self-Managed Memory
#
# The self-managed strategy stores chat events in S3 and sends notifications
# via SNS when memory extraction jobs complete. A Lambda function processes
# the S3 payloads, extracts meeting decisions using Bedrock, and ingests
# citation-enriched memories back into AgentCore.
#
# Pipeline: Chat Event → S3 → SNS → SQS → Lambda → Bedrock Extraction → AgentCore

# In[5]:


# Initialize AWS utilities and MemoryClient
aws_utils = AWSUtils(region_name=REGION)
client = MemoryClient(region_name=REGION)

# Also create a direct S3 client for storing raw interactions
s3_client = boto3.client("s3", region_name=REGION)

memory_name = "CompanyMOMComplianceMemory"

# --- Step 2a: Create S3 bucket for chat event payloads ---
s3_bucket_name = aws_utils.create_s3_bucket("mom-compliance-payloads")
logger.info(f"S3 bucket for MOM payloads: {s3_bucket_name}")

# --- Step 2a-2: Create DynamoDB table for per-message storage ---
dynamodb_table_name = aws_utils.create_dynamodb_table("mom-compliance-messages")
logger.info(f"DynamoDB table for MOM messages: {dynamodb_table_name}")

# --- Step 2b: Create SNS topic for memory job notifications ---
sns_topic_arn = aws_utils.create_sns_topic("mom-compliance-notifications")
logger.info(f"SNS topic: {sns_topic_arn}")

# --- Step 2c: Create SQS queue and subscribe to SNS ---
sqs_queue_url, sqs_queue_arn = aws_utils.create_sqs_queue_with_sns_subscription(
    queue_name="mom-compliance-queue",
    sns_topic_arn=sns_topic_arn,
)
logger.info(f"SQS queue: {sqs_queue_url}")

# --- Step 2d: Create IAM roles ---
agentcore_role_arn = aws_utils.create_iam_role_for_agentcore(
    role_name="MOMComplianceAgentCoreRole",
    s3_bucket_name=s3_bucket_name,
    sns_topic_arn=sns_topic_arn,
)
logger.info(f"AgentCore IAM role: {agentcore_role_arn}")

lambda_role_arn = aws_utils.create_iam_role_for_lambda(
    role_name="MOMComplianceLambdaRole",
    s3_bucket_name=s3_bucket_name,
    sqs_queue_arn=sqs_queue_arn,
)
logger.info(f"Lambda IAM role: {lambda_role_arn}")

# --- Step 2e: Create Lambda function with citation-enriched handler ---
with open("lambda_function.py", "r") as f:
    lambda_handler_code = f.read()

lambda_function_name = f"mom-compliance-processor-{int(time.time())}"
lambda_function_arn = aws_utils.create_lambda_function(
    function_name=lambda_function_name,
    role_arn=lambda_role_arn,
    handler_code=lambda_handler_code,
    timeout=60,
    use_latest_boto3=True,
)
logger.info(f"Lambda function: {lambda_function_arn}")

# --- Step 2f: Wire SQS → Lambda trigger ---
aws_utils.add_sqs_trigger_to_lambda(lambda_function_name, sqs_queue_arn)

# --- Step 2g: Create memory with self-managed strategy (S3 + SNS) ---
try:
    memory_id = aws_utils.create_memory_with_self_managed_strategy(
        memory_name=memory_name,
        memory_description="Self-managed memory for company-wide MOM compliance with S3 storage, SNS notifications, and citation-enriched extraction",
        role_arn=agentcore_role_arn,
        sns_topic_arn=sns_topic_arn,
        s3_bucket_name=s3_bucket_name,
        strategy_name="MOMComplianceSelfManaged",
        message_trigger_count=5,
        token_trigger_count=1000,
        idle_timeout=900,
        historical_window_size=10,
    )
    logger.info(f"✅ Created self-managed memory: {memory_id}")
except ClientError as e:
    if e.response["Error"]["Code"] == "ValidationException" and "already exists" in str(e):
        memories = client.list_memories()
        memory_id = next(
            (m["id"] for m in memories if m["id"].startswith(memory_name)), None
        )
        logger.info(f"Memory already exists. Using: {memory_id}")
    else:
        raise
except Exception as e:
    logger.error(f"❌ ERROR creating memory: {e}")
    raise


# In[6]:


# Verify episodic strategy is configured
strategies = client.get_memory_strategies(memory_id)
print(json.dumps(strategies, indent=2, default=str))


# ## Step 3: Create MOM Compliance Tools
# 
# These tools enable the agent to:
# - Ingest and parse meeting minutes
# - Record decisions to a local ledger for fast conflict checking
# - Detect conflicts between decisions from different meetings/departments
# - Search past decisions and action items

# In[7]:


@tool
def ingest_meeting_minutes(
    department: str, meeting_title: str, date: str, attendees: str, content: str
) -> str:
    """Ingest and parse meeting minutes, extracting key decisions and action items.

    Args:
        department: Department that held the meeting (e.g., Engineering, Sales, Finance, HR)
        meeting_title: Title of the meeting
        date: Date of the meeting
        attendees: Comma-separated list of attendees
        content: Full text of the meeting minutes

    Returns:
        Structured summary of extracted decisions and action items
    """
    # Store in decision ledger for conflict tracking
    entry = {
        "department": department,
        "meeting_title": meeting_title,
        "date": date,
        "attendees": attendees.split(","),
        "content": content,
        "timestamp": datetime.now().isoformat(),
    }
    decision_ledger.append(entry)

    return f"""📋 MEETING MINUTES INGESTED:

Meeting: {meeting_title}
Department: {department}
Date: {date}
Attendees: {attendees}

Content has been stored in memory. The agent will now extract decisions
and action items, and check for conflicts with other meetings.

Total meetings in ledger: {len(decision_ledger)}"""


@tool
def record_decision(
    department: str, meeting_title: str, decision: str, rationale: str, impact_areas: str
) -> str:
    """Record a key decision made during a meeting for compliance tracking.

    Args:
        department: Department that made the decision
        meeting_title: Meeting where the decision was made
        decision: The decision statement
        rationale: Why the decision was made
        impact_areas: Comma-separated areas impacted by this decision (e.g., budget, timeline, staffing)

    Returns:
        Confirmation with decision details and any preliminary conflict flags
    """
    decision_entry = {
        "type": "decision",
        "department": department,
        "meeting": meeting_title,
        "decision": decision,
        "rationale": rationale,
        "impact_areas": [a.strip() for a in impact_areas.split(",")],
        "timestamp": datetime.now().isoformat(),
    }
    decision_ledger.append(decision_entry)

    # Check for potential conflicts with existing decisions
    potential_conflicts = []
    for entry in decision_ledger:
        if entry.get("type") == "decision" and entry["department"] != department:
            # Check if impact areas overlap
            entry_areas = set(entry.get("impact_areas", []))
            new_areas = set(decision_entry["impact_areas"])
            if entry_areas & new_areas:
                potential_conflicts.append(
                    f"⚠️ Overlapping impact area with {entry['department']}'s "
                    f"decision in '{entry['meeting']}': {entry['decision'][:100]}"
                )

    conflict_text = ""
    if potential_conflicts:
        conflict_text = "\n\n🔍 POTENTIAL CONFLICTS DETECTED:\n" + "\n".join(
            potential_conflicts
        )

    return f"""📌 DECISION RECORDED:
Department: {department}
Meeting: {meeting_title}
Decision: {decision}
Rationale: {rationale}
Impact Areas: {impact_areas}
Recorded: {decision_entry['timestamp']}{conflict_text}"""


@tool
def detect_conflicts(current_decisions: str, department: str) -> str:
    """Analyze current meeting decisions against all stored MOMs to find conflicts.

    This tool compares decisions from the current meeting against decisions
    from ALL other meetings across the company to identify contradictions,
    overlaps, or compliance issues.

    Args:
        current_decisions: Summary of decisions from the current meeting
        department: Department of the current meeting

    Returns:
        Detailed conflict analysis report
    """
    # Gather all decisions from other departments
    other_decisions = [
        entry
        for entry in decision_ledger
        if entry.get("type") == "decision" and entry.get("department") != department
    ]

    if not other_decisions:
        return """✅ NO CONFLICTS FOUND

No decisions from other departments/meetings found in the system.
This appears to be the first set of decisions being tracked.

Recommendation: Continue ingesting MOMs from other departments to enable
cross-meeting conflict detection."""

    # Build comparison report
    report_lines = [
        f"🔍 CONFLICT ANALYSIS REPORT",
        f"{'=' * 50}",
        f"Current Department: {department}",
        f"Comparing against: {len(other_decisions)} decisions from other meetings",
        f"",
        f"Current Decisions Under Review:",
        f"{current_decisions}",
        f"",
        f"{'=' * 50}",
        f"CROSS-MEETING DECISIONS TO CHECK FOR CONFLICTS:",
        f"",
    ]

    for i, entry in enumerate(other_decisions, 1):
        report_lines.extend(
            [
                f"  {i}. [{entry['department']}] {entry['meeting']}",
                f"     Decision: {entry['decision']}",
                f"     Rationale: {entry['rationale']}",
                f"     Impact: {', '.join(entry.get('impact_areas', []))}",
                f"",
            ]
        )

    report_lines.extend(
        [
            f"{'=' * 50}",
            f"",
            f"Please analyze the above decisions for:",
            f"1. DIRECT CONTRADICTIONS - decisions that oppose each other",
            f"2. RESOURCE CONFLICTS - competing for same budget, people, or timeline",
            f"3. STRATEGIC MISALIGNMENT - decisions pulling in different directions",
            f"4. DEPENDENCY ISSUES - one decision blocks or complicates another",
        ]
    )

    return "\n".join(report_lines)


@tool
def capture_action_item(
    task: str, owner: str, due_date: str, department: str, priority: str
) -> str:
    """Capture an action item from meeting minutes.

    Args:
        task: Description of the task to be completed
        owner: Person responsible for completing the task
        due_date: When the task should be completed
        department: Department the action item belongs to
        priority: Priority level (high, medium, low)

    Returns:
        Confirmation of action item capture
    """
    priority_emoji = {"high": "🔴", "medium": "🟡", "low": "🟢"}.get(
        priority.lower(), "⚪"
    )

    action_entry = {
        "type": "action_item",
        "task": task,
        "owner": owner,
        "due_date": due_date,
        "department": department,
        "priority": priority,
        "status": "pending",
        "timestamp": datetime.now().isoformat(),
    }
    decision_ledger.append(action_entry)

    return f"""{priority_emoji} ACTION ITEM CAPTURED:
Task: {task}
Owner: {owner}
Due: {due_date}
Department: {department}
Priority: {priority.upper()}
Status: PENDING"""


@tool
def search_decisions(query: str, department_filter: str) -> str:
    """Search across all stored meeting decisions and action items.

    Args:
        query: Search query to find relevant decisions
        department_filter: Filter by department (use 'all' for all departments)

    Returns:
        Matching decisions and their details
    """
    results = []

    for entry in decision_ledger:
        # Filter by department if specified
        if department_filter.lower() != "all":
            if entry.get("department", "").lower() != department_filter.lower():
                continue

        # Simple keyword matching against decision content
        searchable = json.dumps(entry).lower()
        if query.lower() in searchable:
            if entry.get("type") == "decision":
                results.append(
                    f"📌 [{entry['department']}] {entry['meeting']}: {entry['decision']}"
                )
            elif entry.get("type") == "action_item":
                results.append(
                    f"📋 [{entry['department']}] {entry['task']} → {entry['owner']} (Due: {entry['due_date']})"
                )

    if not results:
        return f"No results found for '{query}' in {'all departments' if department_filter.lower() == 'all' else department_filter}"

    return f"""🔎 SEARCH RESULTS for '{query}':
{'Department: ' + department_filter if department_filter.lower() != 'all' else 'All departments'}

{chr(10).join(results)}

Total matches: {len(results)}"""


@tool
def get_compliance_summary() -> str:
    """Generate a compliance summary across all tracked meetings.

    Returns:
        Overview of all meetings, decisions, action items, and potential conflicts
    """
    decisions = [e for e in decision_ledger if e.get("type") == "decision"]
    actions = [e for e in decision_ledger if e.get("type") == "action_item"]
    meetings = [e for e in decision_ledger if e.get("meeting_title")]

    departments = set()
    for entry in decision_ledger:
        dept = entry.get("department")
        if dept:
            departments.add(dept)

    # Check for cross-department impact area overlaps
    conflict_count = 0
    impact_map = {}
    for d in decisions:
        for area in d.get("impact_areas", []):
            if area not in impact_map:
                impact_map[area] = []
            impact_map[area].append(d["department"])

    contested_areas = {
        area: depts for area, depts in impact_map.items() if len(set(depts)) > 1
    }
    conflict_count = len(contested_areas)

    pending_actions = len([a for a in actions if a.get("status") == "pending"])
    high_priority = len(
        [a for a in actions if a.get("priority", "").lower() == "high"]
    )

    summary = f"""📊 COMPANY MOM COMPLIANCE SUMMARY
{'=' * 50}

Departments Tracked: {len(departments)} ({', '.join(sorted(departments)) if departments else 'None'})
Total Meetings Ingested: {len(meetings)}
Total Decisions Recorded: {len(decisions)}
Total Action Items: {len(actions)}
  ├── Pending: {pending_actions}
  └── High Priority: {high_priority}

{'=' * 50}
CONFLICT STATUS: {'⚠️ ' + str(conflict_count) + ' contested impact areas' if conflict_count > 0 else '✅ No conflicts detected'}
"""

    if contested_areas:
        summary += "\nCONTESTED IMPACT AREAS:\n"
        for area, depts in contested_areas.items():
            summary += f"  ⚠️ '{area}' — decisions from: {', '.join(set(depts))}\n"

    return summary


logger.info("✅ MOM compliance tools ready")


# ## Step 4: Create Memory Hook Provider with S3 Storage & Citation Retrieval
#
# The hook provider:
# - Retrieves relevant past MOM memories with citation information before processing queries
# - Saves MOM interactions as events for the self-managed extraction pipeline
# - Also stores raw interaction payloads in S3 for persistent citation tracking
# - Memories extracted by Lambda include citations back to S3 source

# In[ ]:


def get_namespaces(mem_client: MemoryClient, memory_id: str) -> Dict:
    """Get namespace mapping for memory strategies."""
    strategies = mem_client.get_memory_strategies(memory_id)
    result = {}
    for strategy in strategies:
        reflection_config = strategy.get("reflectionConfiguration", {})
        result[strategy["type"]] = {
            "namespaces": strategy.get("namespaces", []),
            "reflectionNamespaces": reflection_config.get("namespaces", []),
        }
    return result


class MOMEpisodicMemoryHooks(HookProvider):
    """Memory hooks for MOM compliance with self-managed memory, S3 storage, DynamoDB, and citations."""

    def __init__(self, memory_id: str, client: MemoryClient, s3_bucket: str = None, dynamodb_table_name: str = None):
        self.memory_id = memory_id
        self.client = client
        self.s3_bucket = s3_bucket
        self.s3_client = boto3.client("s3", region_name=REGION) if s3_bucket else None
        self.dynamodb_table_name = dynamodb_table_name
        self.dynamodb_table = boto3.resource("dynamodb", region_name=REGION).Table(dynamodb_table_name) if dynamodb_table_name else None
        self.namespaces = get_namespaces(self.client, self.memory_id)
        logger.info(f"Namespaces configured: {self.namespaces}")

    def retrieve_mom_episodes_and_reflections(self, event: MessageAddedEvent):
        """Retrieve relevant past MOM memories with citation info before processing."""
        messages = event.agent.messages
        if messages[-1]["role"] != "user" or "toolResult" in messages[-1]["content"][0]:
            return

        user_query = messages[-1]["content"][0]["text"]
        actor_id = event.agent.state.get("actor_id")

        if not actor_id:
            logger.warning("Missing actor_id in agent state")
            return

        try:
            all_context = []

            # Retrieve memories from the self-managed strategy namespace
            # The Lambda function stores extracted memories under /compliance/actor/{actorId}/meetings/
            compliance_namespace = f"/compliance/actor/{actor_id}/meetings/"
            try:
                memories = self.client.retrieve_memories(
                    memory_id=self.memory_id,
                    namespace=compliance_namespace,
                    query=user_query,
                    top_k=5,
                )

                for mem in memories:
                    if isinstance(mem, dict):
                        content = mem.get("content", {})
                        if isinstance(content, dict):
                            text = content.get("text", "").strip()
                            if text:
                                # Citation info is embedded in the text by the Lambda
                                all_context.append(f"[PAST MOM EPISODE] {text}")
            except Exception:
                pass  # No memories yet

            # Also retrieve from OTHER departments for conflict detection
            other_departments = ["engineering", "sales", "finance", "hr", "marketing", "product"]
            for dept in other_departments:
                if dept == actor_id:
                    continue
                dept_namespace = f"/compliance/actor/{dept}/meetings/"
                try:
                    cross_memories = self.client.retrieve_memories(
                        memory_id=self.memory_id,
                        namespace=dept_namespace,
                        query=user_query,
                        top_k=2,
                    )
                    for mem in cross_memories:
                        if isinstance(mem, dict):
                            content = mem.get("content", {})
                            if isinstance(content, dict):
                                text = content.get("text", "").strip()
                                if text:
                                    all_context.append(
                                        f"[OTHER DEPT MOM - {dept.upper()}] {text}"
                                    )
                except Exception:
                    pass  # Department may not have any memories yet

            # Inject context into query
            if all_context:
                context_text = "\n".join(all_context)
                original_text = messages[-1]["content"][0]["text"]
                messages[-1]["content"][0][
                    "text"
                ] = f"Past Meeting Context (with citations):\n{context_text}\n\nCurrent Query: {original_text}"
                logger.info(
                    f"Retrieved {len(all_context)} MOM memories with citations across departments"
                )

        except Exception as e:
            logger.error(f"Failed to retrieve MOM memories: {e}")

    def save_mom_interaction(self, event: AfterInvocationEvent):
        """Save MOM interaction as event and also persist raw payload to S3."""
        try:
            messages = event.agent.messages
            if len(messages) < 2 or messages[-1]["role"] != "assistant":
                return

            # Collect the full interaction including tool uses
            interaction_messages = []
            for msg in messages:
                role = msg["role"].upper()
                content = msg["content"]

                if isinstance(content, list):
                    for item in content:
                        if "text" in item:
                            interaction_messages.append((item["text"], role))
                        elif "toolUse" in item:
                            tool_info = item["toolUse"]
                            tool_text = f"[TOOL: {tool_info.get('name', 'unknown')}]"
                            interaction_messages.append((tool_text, "TOOL"))
                        elif "toolResult" in item:
                            result = (
                                item["toolResult"]
                                .get("content", [{}])[0]
                                .get("text", "")
                            )
                            interaction_messages.append(
                                (f"[RESULT: {result[:300]}]", "TOOL")
                            )

            if interaction_messages:
                actor_id = event.agent.state.get("actor_id")
                session_id = event.agent.state.get("session_id")

                if not actor_id or not session_id:
                    logger.warning("Missing actor_id or session_id")
                    return

                # 1. Store raw interaction payload in S3 for citation tracking
                if self.s3_bucket and self.s3_client:
                    try:
                        s3_key = f"mom-events/{actor_id}/{session_id}/{datetime.now().strftime('%Y%m%d%H%M%S')}.json"
                        payload = {
                            "actor_id": actor_id,
                            "session_id": session_id,
                            "timestamp": datetime.now().isoformat(),
                            "messages": [
                                {"text": text, "role": role}
                                for text, role in interaction_messages
                            ],
                        }
                        self.s3_client.put_object(
                            Bucket=self.s3_bucket,
                            Key=s3_key,
                            Body=json.dumps(payload, indent=2),
                            ContentType="application/json",
                        )
                        s3_uri = f"s3://{self.s3_bucket}/{s3_key}"
                        logger.info(f"📦 Stored MOM interaction in S3: {s3_uri}")
                    except Exception as e:
                        logger.error(f"Failed to store MOM interaction in S3: {e}")

                # 2. Store each message individually in DynamoDB
                if self.dynamodb_table:
                    try:
                        timestamp = datetime.now().isoformat()
                        with self.dynamodb_table.batch_writer() as batch:
                            for idx, (text, role) in enumerate(interaction_messages):
                                sort_key = f"{session_id}#{timestamp}#{idx:04d}"
                                batch.put_item(
                                    Item={
                                        "actor_id": actor_id,
                                        "sort_key": sort_key,
                                        "session_id": session_id,
                                        "timestamp": timestamp,
                                        "message_index": idx,
                                        "role": role,
                                        "text": text[:4000],  # DynamoDB item size guard
                                        "memory_id": self.memory_id,
                                    }
                                )
                        logger.info(
                            f"📦 Stored {len(interaction_messages)} messages in DynamoDB table {self.dynamodb_table_name}"
                        )
                    except Exception as e:
                        logger.error(f"Failed to store messages in DynamoDB: {e}")

                # 3. Create event via AgentCore (triggers self-managed pipeline: SNS → SQS → Lambda)
                self.client.create_event(
                    memory_id=self.memory_id,
                    actor_id=actor_id,
                    session_id=session_id,
                    messages=interaction_messages,
                )
                logger.info("✅ Saved MOM interaction as event (triggers S3/SNS pipeline)")

        except Exception as e:
            logger.error(f"Failed to save MOM interaction: {e}")

    def register_hooks(self, registry: HookRegistry) -> None:
        """Register MOM memory hooks with S3 storage, DynamoDB, and citation retrieval."""
        registry.add_callback(
            MessageAddedEvent, self.retrieve_mom_episodes_and_reflections
        )
        registry.add_callback(AfterInvocationEvent, self.save_mom_interaction)
        logger.info("✅ MOM memory hooks registered (S3 + DynamoDB storage + citation retrieval)")


# ## Step 5: Create MOM Compliance Agent

# In[9]:


episodic_hooks = MOMEpisodicMemoryHooks(memory_id, client, s3_bucket=s3_bucket_name, dynamodb_table_name=dynamodb_table_name)

mom_agent = Agent(
    hooks=[episodic_hooks],
    model="global.anthropic.claude-haiku-4-5-20251001-v1:0",
    tools=[
        ingest_meeting_minutes,
        record_decision,
        detect_conflicts,
        capture_action_item,
        search_decisions,
        get_compliance_summary,
    ],
    state={"actor_id": COMPANY_ID, "session_id": SESSION_ID},
    system_prompt="""You are an expert MOM (Minutes of Meeting) Compliance Agent with memory of all past company meetings.

Your role:
- Ingest and parse meeting minutes from any department in the company
- Extract key DECISIONS and ACTION ITEMS from meeting minutes
- DETECT CONFLICTS between decisions made in different meetings or departments
- Provide compliance alerts when new decisions contradict existing ones
- Remember all past meetings and use that context to guide current discussions

When you see [PAST MOM EPISODE] context, these are decisions from previous meetings — check for conflicts.
Each memory includes a [Citation: ...] block showing the S3 source, session, and extraction job.
When you see [OTHER DEPT MOM] context, these are decisions from other departments — actively look for contradictions.

CONFLICT DETECTION RULES:
1. BUDGET CONFLICTS: If one department allocates budget that another department also claims
2. TIMELINE CONFLICTS: If one department's deadline makes another's impossible
3. STRATEGIC CONFLICTS: If departments are pulling in opposite directions
4. RESOURCE CONFLICTS: If multiple departments plan to use the same people/resources
5. POLICY CONFLICTS: If one meeting's policy decision contradicts another

When ingesting MOMs:
1. First use ingest_meeting_minutes to store the raw MOM
2. Then use record_decision for EACH key decision (this enables conflict tracking)
3. Use capture_action_item for each action item
4. Finally use detect_conflicts to check against all other stored decisions
5. Provide a clear summary with any conflict alerts

Always be thorough — a missed conflict could cause real organizational damage.

When referencing past decisions, include the citation source if available so users
can trace back to the original meeting record in S3.""",
)

print("✅ MOM Compliance Agent created with self-managed memory (S3/SNS + citations)")


# ## Step 6: Seed Past Meeting Episodes
# 
# Seed the system with meeting minutes from different departments to demonstrate
# cross-meeting conflict detection.

# In[10]:


# Seed with previous meeting sessions from multiple departments
past_mom_sessions = [
    # === Finance Team Meeting ===
    (
        "Here are the minutes from the Finance team meeting on March 15. "
        "Attendees: CFO Sarah, Controller Mike, VP Finance Tom. "
        "Decision 1: Implement a company-wide budget freeze for Q2 — no new headcount or capital expenditure. "
        "Decision 2: Maximum discount authorization is set at 20% for all sales deals. "
        "Decision 3: All departments must reduce travel budget by 30%. "
        "Action: Mike to send budget freeze memo to all department heads by March 18.",
        "USER",
    ),
    (
        "I've captured the Finance team meeting minutes. Key decisions: "
        "1) Q2 budget freeze — no new headcount/capex, "
        "2) Max discount cap at 20%, "
        "3) 30% travel budget reduction. "
        "Action item assigned to Mike for distributing the memo.",
        "ASSISTANT",
    ),
    ("[TOOL: record_decision]", "TOOL"),
    (
        "[RESULT: 📌 DECISION: Q2 budget freeze, no new headcount or capital expenditure. Dept: Finance]",
        "TOOL",
    ),
    ("[TOOL: record_decision]", "TOOL"),
    (
        "[RESULT: 📌 DECISION: Maximum discount authorization capped at 20% for all sales. Dept: Finance]",
        "TOOL",
    ),
    # === Sales Team Meeting ===
    (
        "Minutes from the Sales team meeting on March 17. "
        "Attendees: VP Sales Lisa, Regional Mgr Dave, Account Exec Jenny. "
        "Decision 1: To close the Acme Corp deal, we're offering a 40% discount on the enterprise license. "
        "Decision 2: Hire 5 new sales reps in Q2 to expand into the West Coast market. "
        "Decision 3: Book the full sales team for the Vegas conference in April — estimated cost $50K. "
        "Action: Dave to draft the Acme Corp proposal with the 40% discount by March 20.",
        "USER",
    ),
    (
        "I've captured the Sales team meeting. CRITICAL CONFLICTS DETECTED: "
        "1) 40% discount CONFLICTS with Finance's 20% cap, "
        "2) Hiring 5 reps CONFLICTS with Q2 budget freeze, "
        "3) $50K conference CONFLICTS with 30% travel budget reduction. "
        "All three Sales decisions directly contradict Finance meeting decisions from March 15.",
        "ASSISTANT",
    ),
    ("[TOOL: detect_conflicts]", "TOOL"),
    (
        "[RESULT: ⚠️ 3 CONFLICTS DETECTED between Sales (March 17) and Finance (March 15)]",
        "TOOL",
    ),
    # === Engineering Team Meeting ===
    (
        "Minutes from Engineering team meeting on March 18. "
        "Attendees: CTO Alex, Eng Director Priya, Lead Dev Sam. "
        "Decision 1: Migrate production infrastructure from AWS to GCP by end of Q2. "
        "Decision 2: Hire 3 senior DevOps engineers to handle the migration. "
        "Decision 3: Allocate $200K for new GCP infrastructure setup. "
        "Action: Sam to create the migration plan by March 25.",
        "USER",
    ),
    (
        "Engineering meeting captured. CONFLICTS DETECTED: "
        "1) Hiring 3 DevOps engineers CONFLICTS with Q2 budget freeze (no new headcount), "
        "2) $200K GCP spend CONFLICTS with budget freeze (no capital expenditure). "
        "The cloud migration plan requires both new headcount and major capex, both of which "
        "are frozen per Finance's March 15 decision.",
        "ASSISTANT",
    ),
    ("[TOOL: detect_conflicts]", "TOOL"),
    (
        "[RESULT: ⚠️ 2 CONFLICTS DETECTED between Engineering (March 18) and Finance (March 15)]",
        "TOOL",
    ),
]

try:
    client.create_event(
        memory_id=memory_id,
        actor_id=COMPANY_ID,
        session_id="seed_mom_session_001",
        messages=past_mom_sessions,
    )
    print("✅ Seeded past MOM episodes from Finance, Sales, and Engineering")
    print("⏳ Note: Episode extraction happens in background (~1 minute)")
except Exception as e:
    print(f"⚠️ Error seeding history: {e}")

# Also populate the local decision ledger with the seeded decisions
decision_ledger.extend(
    [
        {
            "type": "decision",
            "department": "Finance",
            "meeting": "Finance Team Meeting - March 15",
            "decision": "Company-wide Q2 budget freeze — no new headcount or capital expenditure",
            "rationale": "Cost control measures for Q2",
            "impact_areas": ["budget", "headcount", "capex"],
            "timestamp": "2026-03-15T10:00:00",
        },
        {
            "type": "decision",
            "department": "Finance",
            "meeting": "Finance Team Meeting - March 15",
            "decision": "Maximum discount authorization capped at 20% for all sales deals",
            "rationale": "Protect margins during budget freeze",
            "impact_areas": ["pricing", "sales", "revenue"],
            "timestamp": "2026-03-15T10:00:00",
        },
        {
            "type": "decision",
            "department": "Finance",
            "meeting": "Finance Team Meeting - March 15",
            "decision": "All departments must reduce travel budget by 30%",
            "rationale": "Part of Q2 cost reduction initiative",
            "impact_areas": ["travel", "budget"],
            "timestamp": "2026-03-15T10:00:00",
        },
        {
            "type": "decision",
            "department": "Sales",
            "meeting": "Sales Team Meeting - March 17",
            "decision": "Offer Acme Corp 40% discount on enterprise license",
            "rationale": "Strategic account — potential $2M annual deal",
            "impact_areas": ["pricing", "sales", "revenue"],
            "timestamp": "2026-03-17T14:00:00",
        },
        {
            "type": "decision",
            "department": "Sales",
            "meeting": "Sales Team Meeting - March 17",
            "decision": "Hire 5 new sales reps in Q2 for West Coast expansion",
            "rationale": "West Coast market opportunity",
            "impact_areas": ["headcount", "budget", "sales"],
            "timestamp": "2026-03-17T14:00:00",
        },
        {
            "type": "decision",
            "department": "Sales",
            "meeting": "Sales Team Meeting - March 17",
            "decision": "Book full sales team for Vegas conference — $50K",
            "rationale": "Lead generation opportunity",
            "impact_areas": ["travel", "budget"],
            "timestamp": "2026-03-17T14:00:00",
        },
        {
            "type": "decision",
            "department": "Engineering",
            "meeting": "Engineering Team Meeting - March 18",
            "decision": "Migrate production from AWS to GCP by end of Q2",
            "rationale": "Better ML/AI tooling on GCP",
            "impact_areas": ["infrastructure", "budget", "capex"],
            "timestamp": "2026-03-18T09:00:00",
        },
        {
            "type": "decision",
            "department": "Engineering",
            "meeting": "Engineering Team Meeting - March 18",
            "decision": "Hire 3 senior DevOps engineers for cloud migration",
            "rationale": "Need specialized GCP expertise",
            "impact_areas": ["headcount", "budget"],
            "timestamp": "2026-03-18T09:00:00",
        },
        {
            "type": "decision",
            "department": "Engineering",
            "meeting": "Engineering Team Meeting - March 18",
            "decision": "Allocate $200K for GCP infrastructure setup",
            "rationale": "Migration requires new infrastructure provisioning",
            "impact_areas": ["budget", "capex", "infrastructure"],
            "timestamp": "2026-03-18T09:00:00",
        },
    ]
)
print(f"📊 Decision ledger populated with {len(decision_ledger)} entries")


# ## Step 7: Test MOM Compliance Scenarios
# 
# Test the agent's ability to recall past meetings and detect conflicts.

# In[12]:


# Test 1: Query past Finance decisions — should recall from episodic memory
response1 = mom_agent(
    "What budget decisions did the Finance team make recently?"
)
print(f"Agent: {response1}")


# In[13]:


# Test 2: Detect conflicts for Sales — should flag the discount and hiring conflicts
response2 = mom_agent(
    "The Sales team wants to offer a 40% discount to close the Acme Corp deal. "
    "Is this compliant with company decisions?"
)
print(f"Agent: {response2}")


# In[14]:


# Test 3: Ingest a NEW meeting that creates MORE conflicts
response3 = mom_agent(
    """Here are the minutes from the HR team meeting held on March 20.

Attendees: CHRO Maria, HR Director James, Recruiter Kate

Discussion points:
1. We need to launch a company-wide hiring initiative — target 20 new hires across all departments in Q2
2. The annual team offsite is confirmed for Hawaii in May — estimated budget $120K
3. We're implementing a new employee referral bonus program — $5K per successful referral

Please ingest these minutes, record the decisions, and check for conflicts with other meetings."""
)
print(f"Agent: {response3}")


# In[ ]:


# Test 4: Get overall compliance summary
response4 = mom_agent(
    "Give me a full compliance summary of all meetings tracked so far. "
    "What conflicts exist across departments?"
)
print(f"Agent: {response4}")


# In[ ]:


# Test 5: Search for specific decision topics
response5 = mom_agent(
    "Search all meetings for decisions related to 'budget' across all departments."
)
print(f"Agent: {response5}")


# In[ ]:


# Test 6: Ask about conflict resolution guidance
response6 = mom_agent(
    "Given all the conflicts detected between Finance, Sales, Engineering, and HR meetings, "
    "what is your recommended resolution for each conflict? "
    "Which decisions should take priority and why?"
)
print(f"Agent: {response6}")


# ## Step 8: Verify Memory Storage and Citations

# In[15]:


print("\n📚 MOM Compliance Memory Summary (Self-Managed with Citations):")
print("=" * 60)

# Check extracted memories with citations from the self-managed namespace
compliance_namespace = f"/compliance/actor/{COMPANY_ID}/meetings/"

try:
    memories = client.retrieve_memories(
        memory_id=memory_id,
        namespace=compliance_namespace,
        query="meeting decisions conflicts budget headcount",
        top_k=5,
    )

    print(f"\nEXTRACTED MOM MEMORIES ({len(memories)} found):")
    for i, mem in enumerate(memories, 1):
        if isinstance(mem, dict):
            content = mem.get("content", {})
            if isinstance(content, dict):
                text = content.get("text", "")[:300] + "..."
                print(f"  {i}. {text}")

except Exception as e:
    print(f"Note: No extracted memories found yet (Lambda extraction takes ~1 min): {e}")

# Verify S3 bucket has stored payloads
try:
    s3_objects = s3_client.list_objects_v2(
        Bucket=s3_bucket_name,
        Prefix="mom-events/",
        MaxKeys=10,
    )
    stored_count = s3_objects.get("KeyCount", 0)
    print(f"\n📦 S3 STORED PAYLOADS: {stored_count} objects in s3://{s3_bucket_name}/mom-events/")
    if "Contents" in s3_objects:
        for obj in s3_objects["Contents"][:5]:
            print(f"  • {obj['Key']} ({obj['Size']} bytes)")
except Exception as e:
    print(f"Note: S3 bucket check: {e}")

print("\n" + "=" * 60)


# ## Key Takeaways
# 
# 1. **S3 storage for chat events** — raw meeting interactions are persisted in S3
#    for durable storage and citation tracking
# 2. **SNS/SQS/Lambda pipeline** — memory extraction is triggered automatically via
#    SNS notifications, with Lambda processing S3 payloads using Bedrock
# 3. **Citation-enriched memories** — each extracted memory includes citation metadata
#    (S3 URI, session ID, job ID, timestamps) linking back to the source
# 4. **Cross-meeting conflict detection** — decisions from one meeting are automatically
#    checked against all other stored MOMs across the company
# 5. **Multi-department namespace queries** — the agent retrieves memories from ALL
#    departments, enabling company-wide compliance checking
# 6. **Local decision ledger + self-managed memory** — immediate conflict checking via
#    in-memory ledger, plus long-term memory with citations via AgentCore
# 
# Common conflict types detected:
# - Budget freeze vs. new spending
# - Headcount freeze vs. hiring plans
# - Discount caps vs. discount offers
# - Travel restrictions vs. conference/offsite bookings
# 
# ## Clean Up
#
# Clean up all AWS resources: S3 bucket, SNS topic, SQS queue, Lambda function,
# IAM roles, and memory resource.

# In[16]:


# Uncomment to delete all resources
try:
    aws_utils.cleanup_resources()
    print("✅ All MOM Compliance AWS resources cleaned up")
except Exception as e:
    print(f"Error during cleanup: {e}")

