"""GitLab API client wrapper using python-gitlab.

Provides project lookup, merge request listing, diff retrieval,
branching, committing, pushing, and merge request management.
"""

import json
import os
import subprocess
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import gitlab
import requests
from gitlab.v4.objects import Project as GitlabProject


@dataclass
class GitLabClient:
    """Manages interactions with the GitLab API for repository and MR operations.

    Supports both local git operations (branch, commit, push) and remote
    API operations (list MRs, get diffs, post comments, create MRs).
    """

    local_repository_path: str = "."
    _gitlab_client: gitlab.Gitlab = field(default=None, repr=False)
    gitlab_api_host: str = None
    gitlab_token: str = None

    def __post_init__(self):
        self.gitlab_api_host = os.getenv("GITLAB_API_HOST", "gitlab.example.com")
        self.gitlab_token = os.getenv("GITLAB_TOKEN") or os.getenv("GITLAB_MR_TOKEN")

    def _ensure_client(self):
        """Lazily initialize the python-gitlab client."""
        if not self._gitlab_client:
            self._gitlab_client = gitlab.Gitlab(
                url=f"https://{self.gitlab_api_host}",
                private_token=self.gitlab_token,
            )

    # ─────────────────────────────────────────────────────────────
    # Project lookup
    # ─────────────────────────────────────────────────────────────

    def get_project_by_id(self, project_id) -> GitlabProject:
        """Fetch a project by numeric ID."""
        self._ensure_client()
        return self._gitlab_client.projects.get(project_id)

    def get_project_by_namespace(self, project_name_with_namespace: str) -> GitlabProject:
        """Fetch a project by 'namespace/name' slug."""
        self._ensure_client()
        return self._gitlab_client.projects.get(project_name_with_namespace)

    # ─────────────────────────────────────────────────────────────
    # Merge request operations
    # ─────────────────────────────────────────────────────────────

    def get_merged_merge_requests(self, project_id, **kwargs) -> List:
        """List merged MRs for a project. Supports all python-gitlab filter kwargs.

        Common kwargs: updated_after, created_after, get_all, per_page, order_by, sort.
        """
        project = self.get_project_by_id(project_id)
        return project.mergerequests.list(state="merged", **kwargs)

    def get_opened_merge_requests(self, project_id, **kwargs) -> List:
        """List open MRs for a project."""
        project = self.get_project_by_id(project_id)
        return project.mergerequests.list(state="opened", **kwargs)

    def get_merge_request_changes(self, project_id, merge_request_iid) -> Dict:
        """Get file-level diffs for a specific MR.

        Returns dict with 'changes' key containing list of file diffs.
        Each diff has: old_path, new_path, diff (unified format), new_file, deleted_file.
        """
        project = self.get_project_by_id(project_id)
        mr = project.mergerequests.get(merge_request_iid)
        return mr.changes()

    def post_comment_to_merge_request(self, project_id, merge_request_iid, comment: str):
        """Post a note/comment on a merge request."""
        url = (
            f"https://{self.gitlab_api_host}/api/v4/projects/{project_id}"
            f"/merge_requests/{merge_request_iid}/notes"
        )
        headers = {"PRIVATE-TOKEN": self.gitlab_token, "Content-Type": "application/json"}
        response = requests.post(url, headers=headers, data=json.dumps({"body": comment}))
        response.raise_for_status()
        return response

    def create_merge_request(self, project_id, source_branch, target_branch, title, **kwargs):
        """Create a new merge request.

        Additional kwargs: description, labels, assignee_ids, reviewer_ids.
        """
        project = self.get_project_by_id(project_id)
        return project.mergerequests.create({
            "source_branch": source_branch,
            "target_branch": target_branch,
            "title": title,
            **kwargs,
        })

    # ─────────────────────────────────────────────────────────────
    # Repository file operations
    # ─────────────────────────────────────────────────────────────

    def get_repo_tree(self, project_id, ref: str, path: str) -> List[Dict]:
        """Return repository tree (file listing) for a given ref and path."""
        project = self.get_project_by_id(project_id)
        return project.repository_tree(path=path, ref=ref, recursive=True, all=True)

    def get_file_content(self, project_id, file_path: str, ref: str) -> str:
        """Fetch raw file content at a specific ref."""
        import base64
        project = self.get_project_by_id(project_id)
        f = project.files.get(file_path=file_path, ref=ref)
        return base64.b64decode(f.content).decode("utf-8")

    # ─────────────────────────────────────────────────────────────
    # Local git operations
    # ─────────────────────────────────────────────────────────────

    def set_git_config(self, name: str, email: str):
        """Configure local git user for commits."""
        subprocess.check_call(["git", "config", "user.name", name], cwd=self.local_repository_path)
        subprocess.check_call(["git", "config", "user.email", email], cwd=self.local_repository_path)

    def checkout_new_branch(self, branch_name: str):
        """Create and checkout a new branch."""
        subprocess.check_call(["git", "checkout", "-b", branch_name], cwd=self.local_repository_path)

    def add_and_commit(self, file_path: str, message: str):
        """Stage a file and commit."""
        subprocess.check_call(["git", "add", file_path], cwd=self.local_repository_path)
        subprocess.check_call(["git", "commit", "-m", message], cwd=self.local_repository_path)

    def push(self, remote: str, branch: str, timeout: int = 60):
        """Push branch to remote using OAuth token authentication."""
        token = os.environ.get("GITLAB_MR_TOKEN", self.gitlab_token)
        push_url = f"https://oauth2:{token}@{self.gitlab_api_host}/project.git"
        subprocess.run(
            ["git", "push", push_url, branch],
            cwd=self.local_repository_path,
            check=True,
            timeout=timeout,
        )

    def has_changes(self, file_path: str) -> bool:
        """Check if a file has uncommitted changes."""
        result = subprocess.check_output(
            ["git", "status", "--porcelain", file_path],
            cwd=self.local_repository_path,
        )
        return bool(result.strip())
