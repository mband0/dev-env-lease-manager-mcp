# QA release events

Enable per environment by adding a release_events object under its metadata. Specify tenant_id, project_id, workflow_id, types, qa_agent, approver, key_file and the signed callback URL. Select the subscribe and publish permissions in Agent HQ. Include lease_id, environment_id, commit_sha, review_commit, qa_verified_commit and queue_id in the webhook evidence. Use a dedicated local port for each listener.

Run the listener with the same virtual environment, state database and configuration file as MCP.

    python -m dev_env_lease_manager.listener --config config/environments.json --environment agency-crm-dev --port 3652

Only the listener receives QA and approval outcomes. The MCP client still authenticates as the calling developer for the existing active-owner check. The listener uses no general Agent HQ API credential. A valid QA pass records the baseline, exact tested Git revision and review event, releases the matching lease and schedules a queue wake in one SQLite transaction. The wake survives restarts. An approval belongs to that precise lease and revision. Rook uses the original lease ID for dry-run and deployment, including after another task acquires dev. Deployment rebuilds the pinned source with frozen dependencies. It requires that the production base has not changed and the approved SHA is exactly the upstream tip. A differing integration commit needs QA and approval again.

For failed delivery, inspect Agent HQ Integrations and the PM2 listener log. Fix the cause and replay the failed event. Never replay an approval against a different revision. For a process failure during deployment, inspect the running build and deployment lock before retrying. An interrupted production deployment stays held for investigation. No automatic production replay occurs.
