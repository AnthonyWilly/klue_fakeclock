"""Interruption always finalizes the run report.

Signals, a dead log pipe, a stalled terminal and a dead usage process must
never leave ``run.json`` running.
"""
import json
import os
from pathlib import Path
import queue
import shutil
import signal
import subprocess
import sys
import textwrap
import threading
import time
from unittest.mock import Mock

import pytest

import main as entrypoint
import run_report
from run_report import RunReport
from workload.usage.usage_manager import UsageManager

from test_run_lifecycle import BASE_ARGS, ROOT, lifecycle  # noqa: F401  (fixture)


@pytest.fixture(autouse=True)
def no_cluster(monkeypatch):
    monkeypatch.setattr(entrypoint.Main, 'apply_nodepool', Mock())
    monkeypatch.setattr(entrypoint.Main, 'run_tracer', Mock())


def run_main(tmp_path, monkeypatch, run_manager):
    """Run the real entry point; ``run_manager(report)`` replaces the replay."""
    monkeypatch.setattr(entrypoint.Main, 'run_manager', lambda self: run_manager(self.report))
    output = tmp_path / 'out'
    code = entrypoint.main(BASE_ARGS + ['--output-dir', str(output)])
    return code, json.loads((output / 'run.json').read_text()), output


class BrokenStdout:
    def write(self, text):
        raise BrokenPipeError(32, 'Broken pipe')

    def flush(self):
        raise BrokenPipeError(32, 'Broken pipe')


class BlockedStdout:
    """A terminal whose reader is alive but stalled."""
    def __init__(self):
        self.release = threading.Event()
        self.blocked = threading.Event()

    def write(self, text):
        self.blocked.set()
        self.release.wait(10)
        return len(text)

    def flush(self):
        pass


def test_handler_records_without_io_or_lock_even_inside_save(tmp_path, monkeypatch, capsys):
    dump = run_report.json.dump
    seen = {}
    def run_manager(report):
        handler = signal.getsignal(signal.SIGINT)
        report.stage('collection')
        report.issue = Mock(side_effect=AssertionError('handler wrote an issue'))
        save = report.save
        report.save = Mock(side_effect=save)
        capsys.readouterr()
        def interrupted_dump(data, stream, **kwargs):
            # The signal lands in the middle of serializing the report.
            stream.write('{"partial": ')
            report.save.reset_mock()
            handler(signal.SIGINT, None)
            seen['saves'] = report.save.call_count
            seen['lock_free'] = report.lock.acquire(blocking=False)
            if seen['lock_free']:
                report.lock.release()
            stream.seek(0)
            stream.truncate()
            dump(data, stream, **kwargs)
        monkeypatch.setattr(run_report.json, 'dump', interrupted_dump)
        report.update(marker=1)
        monkeypatch.setattr(run_report.json, 'dump', dump)
        seen['output'] = capsys.readouterr().out
        del report.issue, report.save
        assert json.loads(report.path.read_text())['marker'] == 1
        report.finish()
    code, data, output = run_main(tmp_path, monkeypatch, run_manager)
    assert code == 0
    assert seen == dict(saves=0, lock_free=True, output='')
    assert data['status'] == 'interrupted' and data['finished_at']
    assert [error['message'] for error in data['errors']] == [
        'received signal 2; completing bounded cleanup']
    assert not list(output.glob('.run-*.tmp'))


def test_second_signal_inside_finish_does_not_abort_finalization(tmp_path, monkeypatch):
    dump = run_report.json.dump
    def run_manager(report):
        handler = signal.getsignal(signal.SIGINT)
        report.stage('replay')
        def signalled_dump(*args, **kwargs):
            handler(signal.SIGINT, None)
            return dump(*args, **kwargs)
        monkeypatch.setattr(run_report.json, 'dump', signalled_dump)
        handler(signal.SIGINT, None)
    code, data, _ = run_main(tmp_path, monkeypatch, run_manager)
    assert code == 130
    assert data['status'] == 'interrupted' and data['finished_at']
    assert data['errors'][0]['message'] == 'received signal 2'


class SignallingEvent(threading.Event):
    """Delivers a second Ctrl-C when cleanup starts."""
    handler = None

    def set(self):
        super().set()
        if self.handler is not None:
            handler, self.handler = self.handler, None
            handler(signal.SIGINT, None)


def test_second_signal_inside_coordinator_cleanup_keeps_teardown(tmp_path, monkeypatch, lifecycle):  # noqa: F811
    result, report, _ = lifecycle
    monkeypatch.setattr(entrypoint, 'RunReport', lambda *args, **kwargs: report)
    result.clock.cancel = SignallingEvent()
    def first_signal():
        handler = signal.getsignal(signal.SIGINT)
        result.clock.cancel.handler = handler
        handler(signal.SIGINT, None)
    result.prepare_observability = Mock(side_effect=first_signal)
    monkeypatch.setattr(entrypoint.Main, 'run_manager', lambda self: result.run())
    assert entrypoint.main(BASE_ARGS + ['--output-dir', str(report.output_dir)]) == 130
    assert result.clock.cancel.handler is None
    result.workload_manager.tear_down.assert_called_once()
    result.workload_manager.release_usage_queues.assert_called()
    data = json.loads(report.path.read_text())
    assert data['status'] == 'interrupted' and data['finished_at']
    assert data['phases']['teardown']['result'] == 'completed'


def test_sighup_is_handled_like_sigterm_and_previous_handler_restored(tmp_path, monkeypatch):
    previous = Mock()
    signal.signal(signal.SIGHUP, previous)
    try:
        installed = []
        def run_manager(report):
            installed.append(signal.getsignal(signal.SIGHUP))
            report.stage('replay')
            os.kill(os.getpid(), signal.SIGHUP)
            time.sleep(1)
            raise AssertionError('SIGHUP did not stop the replay')
        code, data, _ = run_main(tmp_path, monkeypatch, run_manager)
        assert installed and installed[0] is not previous
        assert signal.getsignal(signal.SIGHUP) is previous
    finally:
        signal.signal(signal.SIGHUP, signal.SIG_DFL)
    previous.assert_not_called()
    assert code == 130
    assert data['status'] == 'interrupted' and data['finished_at']


def test_sighup_during_collection_only_requests_interruption(tmp_path, monkeypatch):
    def run_manager(report):
        report.stage('collection')
        os.kill(os.getpid(), signal.SIGHUP)
        assert report.interruption_requested
        report.finish()
    code, data, _ = run_main(tmp_path, monkeypatch, run_manager)
    assert code == 0
    assert data['status'] == 'interrupted' and data['finished_at']
    assert data['errors'][0]['message'] == 'received signal 1; completing bounded cleanup'


def test_main_registers_stack_dump_on_sigusr1(tmp_path, monkeypatch):
    def run_manager(report):
        os.kill(os.getpid(), signal.SIGUSR1)
    code, _, output = run_main(tmp_path, monkeypatch, run_manager)
    assert code == 0
    assert 'run_manager' in (output / 'faulthandler.log').read_text()
    assert signal.getsignal(signal.SIGUSR1) is signal.SIG_DFL


@pytest.mark.parametrize('error, status, code', [
    (RuntimeError('replay failed'), 'failed', 1),
    (KeyboardInterrupt('received signal 2'), 'interrupted', 130)])
def test_main_finalizes_before_writing_to_broken_stdout(tmp_path, monkeypatch, error, status, code):
    def run_manager(report):
        monkeypatch.setattr(sys, 'stdout', BrokenStdout())
        raise error
    result, data, _ = run_main(tmp_path, monkeypatch, run_manager)
    assert result == code
    assert data['status'] == status and data['finished_at']
    assert data['errors'][0]['message'] == str(error)


def test_issue_with_broken_stdout_still_saves(tmp_path, monkeypatch):
    report = RunReport(tmp_path / 'out')
    monkeypatch.setattr(sys, 'stdout', BrokenStdout())
    report.issue('log pipe is gone', component='replay')
    assert json.loads(report.path.read_text())['errors'][0]['message'] == 'log pipe is gone'
    report.finish(interrupted=True)
    assert json.loads(report.path.read_text())['status'] == 'interrupted'


def test_stalled_terminal_never_holds_the_report(tmp_path, monkeypatch):
    report = RunReport(tmp_path / 'out')
    terminal = BlockedStdout()
    monkeypatch.setattr(sys, 'stdout', terminal)
    writer = threading.Thread(target=report.issue, args=('echo stalls',), daemon=True)
    writer.start()
    try:
        assert terminal.blocked.wait(5)
        finisher = threading.Thread(target=lambda: (report.save(), report.finish(interrupted=True)),
                                    daemon=True)
        finisher.start()
        finisher.join(2)
        assert not finisher.is_alive(), 'echo held the report lock'
        data = json.loads(report.path.read_text())
        assert data['status'] == 'interrupted' and data['errors'][0]['message'] == 'echo stalls'
    finally:
        terminal.release.set()
        writer.join(5)


def test_issue_without_echo_returns_the_line(tmp_path, capsys):
    report = RunReport(tmp_path / 'out')
    line = report.issue('deferred', component='main', echo=False)
    assert capsys.readouterr().out == ''
    assert line.startswith('[RUN] errors: ') and '"deferred"' in line


def test_init_output_failure_still_fails(tmp_path, monkeypatch):
    def broken(*args, **kwargs):
        raise BrokenPipeError(32, 'Broken pipe')
    monkeypatch.setattr(run_report, 'print', broken, raising=False)
    monkeypatch.setattr(sys, 'argv', ['run_report.py', 'init', '--output-dir', str(tmp_path / 'out')])
    with pytest.raises(BrokenPipeError):
        run_report.main()


@pytest.mark.parametrize('action', ['finish', 'end'])
def test_cli_hangup_exit_code_is_interrupted(tmp_path, action):
    report = RunReport(tmp_path / 'out')
    report.begin_phase('external_setup')
    helper = [sys.executable, str(ROOT / 'src/run_report.py')]
    command = helper + [action, '--output-dir', str(report.output_dir), '--exit-code', '129']
    if action == 'end':
        command += ['--phase', 'external_setup']
    subprocess.run(command, check=True)
    data = json.loads(report.path.read_text())
    if action == 'finish':
        assert data['status'] == 'interrupted'
    else:
        assert data['phases']['external_setup']['result'] == 'interrupted'


def test_measurement_hangup_exit_code_is_interrupted(tmp_path):
    report = RunReport(tmp_path / 'out')
    journal = tmp_path / 'measurements.jsonl'
    journal.write_text(json.dumps(dict(name='install', event='begin', time=1)) + '\n'
                       + json.dumps(dict(name='install', event='end', time=2, exit_code=129)) + '\n')
    report.import_measurements(journal)
    assert report.data['phases']['install']['result'] == 'interrupted'


def test_usage_process_ignores_ctrl_c_and_hangup(monkeypatch):
    import workload.usage.usage_manager as usage_module
    monkeypatch.setattr(usage_module, 'K8SAPI', Mock(side_effect=RuntimeError('stop here')))
    worker = UsageManager(queue.Queue(), status_queue=queue.Queue())
    with pytest.raises(RuntimeError, match='stop here'):
        worker.run()
    assert signal.getsignal(signal.SIGINT) is signal.SIG_IGN
    assert signal.getsignal(signal.SIGHUP) is signal.SIG_IGN


def test_orphaned_usage_process_stops_without_new_writes(monkeypatch):
    import workload.usage.usage_manager as usage_module
    from test_usage_resource_cache import make_cache
    monkeypatch.setattr(usage_module, 'K8SAPI', Mock())
    monkeypatch.setattr(usage_module, 'ResourceCache', lambda *a, **k: make_cache(start=False))
    monkeypatch.setattr(usage_module.multiprocessing, 'parent_process',
                        lambda: Mock(is_alive=Mock(return_value=False)))
    events, statuses = queue.Queue(), Mock()
    events.put(dict(namespace='ns', name='app', pods={}, event_id=1))
    events.put('STOP')
    worker = UsageManager(events, status_queue=statuses, reconcile_interval_seconds=.01)
    worker.handle_set_usage_event = Mock()
    worker.reconcile_tracked_workloads = Mock()
    worker.run()
    worker.handle_set_usage_event.assert_not_called()
    worker.reconcile_tracked_workloads.assert_not_called()
    assert events.qsize() == 2
    calls = [name for name, *_ in statuses.method_calls]
    # Cache start-up may report; nothing is sent once the coordinator is gone.
    assert calls.count('cancel_join_thread') == 1
    assert 'put' not in calls[calls.index('cancel_join_thread'):]


def test_live_parent_keeps_the_usage_process_running(monkeypatch):
    import workload.usage.usage_manager as usage_module
    monkeypatch.setattr(usage_module.multiprocessing, 'parent_process',
                        lambda: Mock(is_alive=Mock(return_value=True)))
    assert not usage_module.parent_exited()
    monkeypatch.setattr(usage_module.multiprocessing, 'parent_process', lambda: None)
    assert not usage_module.parent_exited()


def test_dead_usage_process_fails_the_run_and_releases_queues(lifecycle):  # noqa: F811
    result, report, _ = lifecycle
    result.workload_manager.drain_usage.side_effect = RuntimeError('queued usage has no running worker')
    with pytest.raises(RuntimeError, match='failed'):
        result.run()
    result.workload_manager.release_usage_queues.assert_called()
    data = json.loads(report.path.read_text())
    assert data['status'] == 'failed' and data['finished_at']


def test_exit_never_joins_a_feeder_blocked_on_a_dead_consumer(tmp_path):
    """Without a reader the feeder blocks once the pipe fills; exit must not wait for it."""
    data = tmp_path / 'workload.json'
    data.write_text(json.dumps({'emulation': []}))
    script = textwrap.dedent(f'''
        import sys
        from unittest.mock import Mock
        import workload.manager as module
        module.K8SAPI = Mock()
        module.KubernetesObjectApplier = Mock()
        manager = module.WorkloadManager({str(data)!r}, 'dynamic', False)
        for _ in range(64):
            manager.usage_queue.put(b'x' * 65536)
        # tear_down never runs, as when the coordinator dies early.
        sys.exit(3)
    ''')
    env = dict(os.environ, PYTHONPATH=str(ROOT / 'src'))
    result = subprocess.run([sys.executable, '-c', script], env=env, capture_output=True,
                            text=True, timeout=15)
    assert result.returncode == 3, result.stderr


def test_shell_hangup_ends_step_with_129_and_keeps_the_log(tmp_path):
    (tmp_path / 'src').mkdir()
    (tmp_path / 'kwok-karpenter-install').mkdir()
    for name in ('run_report.py', 'experiment_clock.py'):
        shutil.copy(ROOT / 'src' / name, tmp_path / 'src' / name)
    shutil.copy(ROOT / 'execute-emulation.sh', tmp_path / 'execute-emulation.sh')
    setup = tmp_path / 'kwok-karpenter-install/setup.sh'
    setup.write_text('#!/bin/bash\nexit 0\n')
    setup.chmod(0o755)
    # The step outlives a hangup of the whole group long enough to write after
    # it: its last line reaches the log only if the log pipe survived.
    (tmp_path / 'src/main.py').write_text(textwrap.dedent('''
        import signal, sys, time
        from run_report import RunReport
        report = RunReport(sys.argv[sys.argv.index('--output-dir') + 1], resume=True)
        report.stage('replay')
        def stop(signum, frame):
            signal.signal(signal.SIGHUP, signal.SIG_IGN)
            time.sleep(.3)
            print('final line after hangup', flush=True)
            report.finish(interrupted=True)
            raise SystemExit(130)
        signal.signal(signal.SIGHUP, stop)
        (report.output_dir / 'owner-ready').touch()
        while True:
            signal.pause()
    '''))
    output = tmp_path / 'output'
    env = dict(os.environ, PATH=str(Path(sys.executable).parent) + os.pathsep + os.environ['PATH'])
    process = subprocess.Popen(['bash', 'execute-emulation.sh', '--sim', '--data-path', 'unused',
                                '--output-dir', str(output)], cwd=tmp_path, env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                               start_new_session=True)
    try:
        deadline = time.monotonic() + 5
        while not (output / 'owner-ready').exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(.01)
        os.killpg(process.pid, signal.SIGHUP)
        stdout, stderr = process.communicate(timeout=10)
        assert process.returncode == 129, stdout + stderr
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
    data = json.loads((output / 'run.json').read_text())
    assert data['status'] == 'interrupted' and data['finished_at']
    assert 'final line after hangup' in (output / 'emulation.log').read_text()


def test_shell_hangup_of_a_step_without_handler_is_interrupted(tmp_path):
    (tmp_path / 'src').mkdir()
    (tmp_path / 'kwok-karpenter-install').mkdir()
    for name in ('run_report.py', 'experiment_clock.py'):
        shutil.copy(ROOT / 'src' / name, tmp_path / 'src' / name)
    shutil.copy(ROOT / 'execute-emulation.sh', tmp_path / 'execute-emulation.sh')
    setup = tmp_path / 'kwok-karpenter-install/setup.sh'
    setup.write_text('#!/bin/bash\ntouch ready\nwhile true; do sleep .05; done\n')
    setup.chmod(0o755)
    output = tmp_path / 'output'
    env = dict(os.environ, PATH=str(Path(sys.executable).parent) + os.pathsep + os.environ['PATH'])
    process = subprocess.Popen(['bash', 'execute-emulation.sh', '--sim', '--data-path', 'unused',
                                '--output-dir', str(output)], cwd=tmp_path, env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 5
        while not (setup.parent / 'ready').exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(.01)
        process.send_signal(signal.SIGHUP)
        stdout, stderr = process.communicate(timeout=10)
        assert process.returncode == 129, stdout + stderr
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()
    data = json.loads((output / 'run.json').read_text())
    assert data['status'] == 'interrupted' and data['finished_at']
    assert data['phases']['external_setup']['result'] == 'interrupted'
