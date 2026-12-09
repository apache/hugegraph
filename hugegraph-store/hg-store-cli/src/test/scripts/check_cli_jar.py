#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check the packaged Store CLI help and local load completion."""

import argparse
import errno
import os
from pathlib import Path, PurePosixPath
import subprocess
import sys
import tempfile
import time
import zipfile


START_CLASS = 'org.apache.hugegraph.store.cli.CliApplication'
USAGE = 'Usage: java -jar <jar-file> <pd-address> <command> <parameters> [separator]'


def check_archive(jar):
    with zipfile.ZipFile(jar) as archive:
        manifest = archive.read('META-INF/MANIFEST.MF').decode('utf-8')
        start_class = next((line.partition(': ')[2] for line in manifest.splitlines()
                            if line.startswith('Start-Class: ')), None)
        if start_class != START_CLASS:
            raise ValueError(f'Expected Start-Class {START_CLASS}, found {start_class or "none"}')
        archive.getinfo(f'BOOT-INF/classes/{START_CLASS.replace(".", "/")}.class')


def check_help(java, jar, args):
    label = ' '.join(args) or 'no arguments'
    notices = set()
    for name, prefix in (('JAVA_TOOL_OPTIONS', 'Picked up'),
                         ('_JAVA_OPTIONS', 'Picked up'),
                         ('JDK_JAVA_OPTIONS', 'NOTE: Picked up')):
        value = os.environ.get(name)
        if value:
            notices.add(f'{prefix} {name}: {value}\n')
    with tempfile.TemporaryDirectory(prefix='hugegraph-store-cli-') as work_dir:
        result = subprocess.run([java, f'-Djava.io.tmpdir={work_dir}', '-jar', str(jar), *args],
                                cwd=work_dir, capture_output=True, text=True, timeout=20)
        stderr = ''.join(line for line in result.stderr.splitlines(keepends=True)
                         if line not in notices)
        if result.returncode or stderr:
            raise ValueError(f'{label} exited with {result.returncode}, stderr: {stderr!r}')
        example = "'<graph>|<table>' '|'"
        if not result.stdout.startswith(USAGE + '\n') or example not in result.stdout:
            raise ValueError(f'{label} printed unexpected usage: {result.stdout!r}')
        side_effects = sorted(path.name for path in Path(work_dir).iterdir())
        if side_effects:
            raise ValueError(f'{label} created files or directories: {", ".join(side_effects)}')
    print(f'{label}: usage printed with exit 0, no unexpected stderr and no files')


def load_command(java, jar, work_dir, params):
    return [java, f'-Djava.io.tmpdir={work_dir}', '-jar', str(jar),
            '127.0.0.1:1', 'load', params, '|']


def check_load_result(label, return_code, output, expected_code, expected_output):
    if return_code != expected_code or expected_output not in output:
        raise ValueError(f'{label} exited with {return_code}, output: {output!r}')
    print(f'{label}: exit {return_code}, {expected_output}')


def check_load(java, jar):
    with tempfile.TemporaryDirectory(prefix='hugegraph-store-cli-load-') as directory:
        work_dir = Path(directory)
        (work_dir / 'empty.tsv').touch()
        (work_dir / 'invalid.tsv').write_text('missing separator\nkey\t\n', encoding='utf-8')
        cases = [
            ('empty file', 'g|empty.tsv|g+v', 0, '0 acknowledged entries, 0 skipped lines'),
            ('trailing separator', 'g|empty.tsv|g+v|', 0,
             '0 acknowledged entries, 0 skipped lines'),
            ('malformed rows', 'g|invalid.tsv|g+v', 0, '0 acknowledged entries, 2 skipped lines'),
            ('missing file', 'g|missing.tsv|g+v', 1, 'Failed to read missing.tsv'),
            ('invalid arguments', 'g', 1, 'Usage: load'),
            ('extra load field', 'g|empty.tsv|g+v|forgotten.tsv', 1, 'Usage: load'),
            ('invalid table', 'g|empty.tsv|not-a-table', 1,
             'Unknown Store table: not-a-table'),
        ]
        if hasattr(os, 'mkfifo'):
            os.mkfifo(work_dir / 'without-writer.tsv')
            cases.append(('missing input with a waiting peer', 'g|missing.tsv,without-writer.tsv|g+v',
                          1, 'Failed to read missing.tsv'))
        for label, params, code, expected in cases:
            command = load_command(java, jar, work_dir, params)
            result = subprocess.run(command, cwd=work_dir, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, timeout=20)
            check_load_result(label, result.returncode, result.stdout, code, expected)

        command = load_command(java, jar, work_dir, 'g|empty.tsv|g+v')
        for label, args in (('missing command parameters', command[:-2]),
                            ('extra shell argument', command + ['forgotten.tsv'])):
            result = subprocess.run(args, cwd=work_dir, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True, timeout=20)
            check_load_result(label, result.returncode, result.stdout, 1, USAGE)

        if hasattr(os, 'mkfifo'):
            check_slow_load(java, jar, work_dir, False)
            check_slow_load(java, jar, work_dir, True)


def open_slow_input(fifo, child):
    deadline = time.monotonic() + 15
    while True:
        try:
            return os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            if error.errno != errno.ENXIO:
                raise
            if child.poll() is not None or time.monotonic() >= deadline:
                raise ValueError(f'Load did not open {fifo.name}') from error
            time.sleep(0.02)


def check_slow_load(java, jar, work_dir, fail_other_input):
    if fail_other_input:
        held_input = work_dir / 'held.tsv'
        failed_input = work_dir / 'failed.tsv'
        os.mkfifo(held_input)
        os.mkfifo(failed_input)
        files = 'held.tsv,failed.tsv'
    else:
        held_input = work_dir / 'slow.tsv'
        os.mkfifo(held_input)
        files = 'slow.tsv,empty.tsv'
    command = load_command(java, jar, work_dir, f'g|{files}|g+v')
    child = subprocess.Popen(command, cwd=work_dir, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True)
    try:
        with os.fdopen(open_slow_input(held_input, child), 'wb') as pipe:
            if fail_other_input:
                with os.fdopen(open_slow_input(failed_input, child), 'wb') as broken_pipe:
                    broken_pipe.write(b'\xff\n')
                output, _ = child.communicate(timeout=20)
                check_load_result('unreadable input with an open peer', child.returncode,
                                  output, 1, 'Failed to read failed.tsv')
                return
            if child.poll() is not None:
                raise ValueError('Load exited with the slow input still open')
            pipe.write(b'malformed row\n')
        output, _ = child.communicate(timeout=20)
        check_load_result('slow input with an empty peer', child.returncode, output, 0,
                          '0 acknowledged entries, 1 skipped lines')
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate()


def check_load_receipts(java, jar):
    fixture = Path(__file__).with_name('StoreLoadFixture.java').resolve()
    with tempfile.TemporaryDirectory(prefix='hugegraph-store-cli-rpc-') as directory:
        with zipfile.ZipFile(jar) as archive:
            for member in archive.namelist():
                path = PurePosixPath(member)
                if path.parent == PurePosixPath('BOOT-INF/lib') and path.suffix == '.jar':
                    archive.extract(member, directory)
        classpath = Path(directory) / 'BOOT-INF/lib/*'
        command = [java, '-Dfile.encoding=UTF-8', '-cp', str(classpath),
                   str(fixture), str(jar)]
        result = subprocess.run(command, cwd=directory, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, timeout=60)
        if result.returncode:
            raise ValueError(f'Load receipt fixture exited with {result.returncode}: '
                             f'{result.stdout}')
        print(result.stdout, end='')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path, help='path to the packaged Store CLI JAR')
    args = parser.parse_args()
    jar = args.jar.resolve()
    java_home = os.environ.get('JAVA_HOME')
    java = str((Path(java_home) / 'bin' / 'java').resolve()) if java_home else 'java'
    try:
        check_archive(jar)
        print(f'Start-Class: {START_CLASS}')
        for help_args in ((), ('-h',), ('--help',)):
            check_help(java, jar, help_args)
        check_load(java, jar)
        check_load_receipts(java, jar)
    except (OSError, KeyError, ValueError, subprocess.TimeoutExpired, zipfile.BadZipFile) as error:
        print(f'Store CLI check failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
