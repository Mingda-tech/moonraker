import asyncio

from moonraker.components.update_manager.git_deploy import (
    GIT_ENV_VARS,
    GitRepo,
    is_git_corruption_message,
)
from moonraker.components.update_manager.update_manager import (
    should_refresh_updater,
)
from moonraker.utils.versions import GitVersion


def test_network_errors_do_not_mark_repository_corrupt():
    assert not is_git_corruption_message(
        "fatal: unable to access 'https://github.com/example/repo.git/': "
        "GnuTLS recv error (-110)"
    )
    assert not is_git_corruption_message(
        "fatal: Could not read from remote repository."
    )


def test_local_object_errors_mark_repository_corrupt():
    assert is_git_corruption_message(
        "error: object file .git/objects/aa/bb is empty"
    )
    assert is_git_corruption_message("fatal: bad object HEAD")


def test_git_low_speed_timeout_environment_name_is_valid():
    assert GIT_ENV_VARS["GIT_HTTP_LOW_SPEED_TIME"] == "20"
    assert all(key == key.strip() for key in GIT_ENV_VARS)


def test_system_updater_is_never_refreshed():
    assert not should_refresh_updater("system")
    assert should_refresh_updater("klipper")
    assert should_refresh_updater("moonraker")


def test_local_version_is_refreshed_before_remote_fetch_failure():
    repo = GitRepo.__new__(GitRepo)
    repo.init_evt = None
    repo.initialized = False
    repo.alias = "klipper"
    repo.git_messages = []
    repo.git_remote = "origin"
    repo.upstream_url = "?"
    repo.recovery_url = "?"
    repo.origin_url = "https://github.com/Mingda-tech/MD_PI_klipper.git"
    repo.git_owner = "?"
    repo.git_repo_name = "?"
    repo.current_commit = "old"
    repo.current_version = GitVersion("v0.13.1-19-g66952d7f-dirty")
    repo.upstream_version = GitVersion("v0.13.1-25-gf8d8e204")
    repo.repo_corrupt = True
    repo.remote_refresh_error = False

    async def no_op(*args, **kwargs):
        return None

    async def remote(*args, **kwargs):
        return repo.origin_url

    async def not_moved():
        return False

    async def rev_parse(*args, **kwargs):
        return "d65d7a1b28a62bb97762b706d0123caaf21307f7"

    async def describe(*args, **kwargs):
        return "v0.13.1-31-gd65d7a1b"

    async def failed_fetch():
        raise RuntimeError("network unavailable")

    repo._check_repo_status = no_op
    repo._verify_repo = lambda *args, **kwargs: None
    repo._find_current_branch = no_op
    repo.remote = remote
    repo._check_moved_origin = not_moved
    repo.rev_parse = rev_parse
    repo.describe = describe
    repo.fetch = failed_fetch
    repo._check_warnings = lambda: None

    try:
        asyncio.run(repo.refresh_repo_state())
    except RuntimeError as error:
        assert str(error) == "network unavailable"
    else:
        raise AssertionError("remote fetch failure was not propagated")

    assert repo.current_commit.startswith("d65d7a1b")
    assert repo.current_version.full_version == "v0.13.1-31-gd65d7a1b"
    assert not repo.current_version.dirty
    assert not repo.repo_corrupt
    assert repo.remote_refresh_error


if __name__ == "__main__":
    test_network_errors_do_not_mark_repository_corrupt()
    test_local_object_errors_mark_repository_corrupt()
    test_git_low_speed_timeout_environment_name_is_valid()
    test_system_updater_is_never_refreshed()
    test_local_version_is_refreshed_before_remote_fetch_failure()
    print("5 safety tests passed")
