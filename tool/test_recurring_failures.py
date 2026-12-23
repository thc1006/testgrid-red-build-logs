"""INDEX.md lists the failures that red cells shared on more than one test or tab. The index showed each
build with its red tests, and nothing put together the builds of different tests or tabs that failed the
same way: from December 9 to 23, 2026, the NFS volume tests failed in 22 runs of six master-blocking jobs (by
Triage's data), spread over 55 specs, none red more than twice on one job, and no list showed them together.

Run: cd tool && python -m unittest test_recurring_failures -v
"""
import os
import re
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import fetch_red_logs as frl  # noqa: E402

NOTE = "\nThere were additional failures detected after the initial failure. These are visible in the timeline\n"


def junit(message):
    """A JUnit failure's message as TestGrid's parser keeps it: Result.Message(140) and truncate in its
    metadata/junit/junit.go (5c3c10b40350) keep the first and last 70 bytes around "..." from 140 bytes on,
    and mark the message if that cut a character in two (strings.ToValidUTF8 with "?")."""
    raw = message.encode()
    if len(raw) >= 140:
        raw = raw[:70] + b"..." + raw[-70:]
    try:
        return raw.decode()
    except UnicodeDecodeError:
        invalid = "[" + chr(0xDC80) + "-" + chr(0xDCFF) + "]+"  # (each byte that is not UTF-8)
        return "invalid utf8: " + re.sub(invalid, "?", raw.decode("utf-8", "surrogateescape"))


def updater(message):
    """A cell's message as TestGrid's updater stores it: truncate in its pkg/updater/updater.go
    (5c3c10b40350, max 140) keeps the first and last 70 bytes around "...", less a character cut in two,
    and again each time it builds the grid again, until the message stays the same."""
    while len(raw := message.encode()) > 140:
        cut = raw[:70].decode(errors="ignore") + "..." + raw[-70:].decode(errors="ignore")
        if cut == message:
            break
        message = cut
    return message


def tg(message):
    return updater(junit(message))


def nfs(pod, line):
    return tg(f'[FAILED] pod "{pod}" did not exit with Success: pod "{pod}" failed to reach Success: Timed out '
              "after 300.041s.\nexpected pod to be Succeeded or Failed, got instead a pod in phase Running\n"
              f"In [It] at: k8s.io/kubernetes/test/e2e/storage/persistent_volumes.go:{line} @ 12/21/26 18:44:05.123\n")


def exec_volume(pod):
    return tg(f'[FAILED] expected pod "{pod}" success: Timed out after 300.000s.\nExpected Pod to be in '
              '<v1.PodPhase>: "Succeeded"\nIn [It] at: k8s.io/kubernetes/test/e2e/framework/pod/output/output.go:263 '
              "@ 12/02/26 08:46:01.965\n")


class FailureKey(unittest.TestCase):
    def test_generated_names_numbers_and_the_line_do_not_matter(self):
        self.assertEqual(frl.failure_key(nfs("pvc-tester-xjzjw", 340)), frl.failure_key(nfs("pvc-tester-8bcm8", 350)))
        # fails: AttributeError: no failure_key
        self.assertEqual(frl.failure_key(nfs("pvc-tester-xjzjw", 340)), ('[FAILED] pod "…" …', "persistent_volumes.go"))
        self.assertEqual(frl.failure_key("[FAILED] Timed out after 300.041s.\nIn [It] at: x/y.go:12 @ t\n"),
                         ("[FAILED] Timed out after Ns", "y.go"))

    def test_where_testgrid_cut_the_first_line_it_ends_after_the_first_name_or_number(self):
        # (TestGrid cut at a fixed byte: how much follows a name or number depends on its length)
        names = ("exec-volume-test-inlinevolume-htsx", "exec-volume-test-preprovisionedpv-xdmf")
        self.assertEqual({frl.failure_key(exec_volume(n)) for n in names}, {('[FAILED] expected pod "…" …', "output.go")})
        # (one it cut is left out: the Secrets tests' pods, named with a UUID, fail apart from the NFS volumes')
        secret = exec_volume("pod-secrets-40616ee9-b2ea-47c1-9d26-eae2f2c890d6")
        self.assertEqual(frl.failure_key(secret), ("[FAILED] expected pod …", "output.go"))
        # (two words cut short tell failures of other tests apart no better than the file: narrow, for one test)
        self.assertEqual([frl.failure_key(exec_volume(n)).narrow for n in names], [False, False])
        self.assertTrue(frl.failure_key(secret).narrow)
        kubectl = tg("[FAILED] error running /workspace/kubernetes/platforms/linux/amd64/kubectl --server=https://"
                     "10.0.0.1 exec pod -- ls " + "o" * 80 + "\nIn [It] at: k8s.io/kubernetes/test/e2e/framework/kubectl/"
                     "builder.go:97 @ 12/19/26 01:02:03.456\n")
        self.assertEqual(frl.failure_key(kubectl), ("[FAILED] error running …", "builder.go"))
        self.assertTrue(frl.failure_key(kubectl).narrow)
        reach = "[FAILED] Could not reach HTTP service through {} after 2m0s: " + "x" * 80 + "\nIn [It] at: a/util.go:49 @ t"
        self.assertEqual({frl.failure_key(tg(reach.format(ip))) for ip in ("10.64.1.23:8080", "10.0.0.5:80")},
                         {("[FAILED] Could not reach HTTP service through N:N …", "util.go")})
        # (where the cut splits a character, TestGrid's parser marks the message "invalid utf8: ")
        dash = tg(reach.replace(":", " —", 1).format("10.0.0.5:80"))
        self.assertTrue(dash.startswith("invalid utf8: "), dash)
        self.assertEqual(frl.failure_key(dash), ("[FAILED] Could not reach HTTP service through …", "util.go"))
        # (with none of them, the words before one that may be cut short)
        words = "[FAILED] " + "abcdefghij " * 10 + "\nIn [It] at: a/b.go:1 @ t"
        self.assertEqual(frl.failure_key(tg(words)), ("[FAILED]" + " abcdefghij" * 5 + " …", "b.go"))
        # (a word that ends where TestGrid's cut, less the byte an aggregate's "[" would take, meets a space is whole)
        words = "[FAILED] yyyy " + "abcdefghij " * 10 + "\nIn [It] at: a/b.go:1 @ t"
        self.assertEqual(words[68], " ")
        self.assertEqual(frl.failure_key(tg(words)), ("[FAILED] yyyy" + " abcdefghij" * 5 + " …", "b.go"))

    def test_a_cut_after_the_first_line_leaves_that_line_whole(self):
        message = tg("[FAILED] Timed out after 300.001s.\nexpected pod to be " + "y" * 120
                     + "\nIn [It] at: k8s.io/kubernetes/test/e2e/node/pod_resize.go:1450 @ t\n")
        self.assertEqual(frl.failure_key(message), ("[FAILED] Timed out after Ns", "pod_resize.go"))

    def test_the_last_go_file_named_whole_is_kept(self):
        message = ("[PANICKED] Test Panicked\nIn [It] at: runtime/panic.go:859 @ t\n"
                   "k8s.io/kubernetes/test/e2e/storage/testsuites/provisioning.go:677 +0x63e\n")
        self.assertEqual(frl.failure_key(message), ("[PANICKED] Test Panicked", "provisioning.go"))
        # (a test's own "..." is not part of a name)
        self.assertEqual(frl.failure_key("[FAILED] boom\nIn [It] at: waiting...foo.go:12 @ t\n"), ("[FAILED] boom", "foo.go"))
        # (where the end TestGrid kept starts in a name, which moves with the width of what follows it, such as
        # the time's fraction, the name does not count; nor one that runs across TestGrid's cut)
        long = ("[FAILED] boom\nk8s.io/x/first.go:12\n" + "M" * 100 + "\nIn [It] at: k8s.io/kubernetes/test/e2e/"
                "a_rather_long_name_of_a_test_file_with_more_words_in_it.go:123 @ 12/21/26 18:44:05{}\n")
        self.assertEqual({frl.failure_key(tg(long.format(f))) for f in (".806", ".81", ".8", "")},
                         {("[FAILED] boom", "first.go")})
        through = "[FAILED] boom\nIn " + "z" * 37 + "pod-tester-{}/" + "M" * 100 + "/testing_test.go:12 @ t\n" + "p" * 51
        self.assertEqual({frl.failure_key(tg(through.format(n))) for n in ("xjzjw", "8bcm8")}, {("[FAILED] boom", "")})

    def test_only_testgrids_cut_is_one(self):
        # (a test's own "..." is not a cut; TestGrid's sits at byte 67 to 70, 67 to 70 bytes before the end)
        self.assertEqual(frl.failure_key("[FAILED] waiting... for pod\nIn [It] at: a/b.go:1 @ t\n"),
                         ("[FAILED] waiting... for pod", "b.go"))
        long = "[FAILED] dialing... " + "z" * 200 + "\nIn [It] at: a/networking.go:453 @ t"
        self.assertEqual(frl.testgrid_cut(tg(long))[0], long[:70])
        self.assertIsNone(frl.testgrid_cut(long))
        self.assertIsNone(frl.testgrid_cut("x" * 68 + "..." + "y" * 20))  # (at TestGrid's byte, but short)
        # (byte 70 cuts an é in two: the parser marks the message, the updater drops what it cuts and cuts again
        # until the message stays the same, keeping a dot of its first "...")
        start, end = frl.testgrid_cut(tg("a" + "é" * 100))
        self.assertEqual((len(start.encode()), len(end.encode()), start[-1]), (70, 70, "."))
        # (a side cut once may be up to 3 bytes short, never longer)
        self.assertEqual(frl.testgrid_cut("a" * 67 + "..." + "b" * 70), ("a" * 67, "b" * 70))
        for message in ("a" * 71 + "..." + "b" * 70, "a" * 70 + "..." + "b" * 66, "a" * 70 + "..." + "b" * 71):
            self.assertIsNone(frl.testgrid_cut(message), message)

    def test_a_go_tests_name_is_kept_as_it_is(self):
        # (its first line is always "Failed"; the next names the test, which may be the line TestGrid cut)
        self.assertEqual(frl.failure_key("Failed\n=== RUN   TestIsConnectionReset\n    util_test.go:43: expected true\n"),
                         ("=== RUN TestIsConnectionReset", "util_test.go"))
        long = ("Failed\n=== RUN   TestAggregatedAPIServer/WithoutWardleFeatureGateAtV1.2\n"
                "    apiserver_test.go:465: expect flunder:badname not admitted\n" + "w" * 100)
        # (cut in the name: what TestGrid keeps of it is the same on each run of the test, when nothing comes
        # before it, such as TestGrid's count of merged runs)
        self.assertEqual(frl.failure_key(tg(long))[0], "=== RUN TestAggregatedAPIServer/WithoutWardleFeatureGateAtV1 …")
        # (with no file, a name such as TestValidate may be another package's test: narrow, for one test)
        self.assertTrue(frl.failure_key("Failed\n=== RUN   TestValidate/empty\n").narrow)
        self.assertFalse(frl.failure_key("Failed\n=== RUN   TestIsConnectionReset\n    util_test.go:43: no\n").narrow)
        # (its numbers are the test's: subtests 2 and 17 are not the same test)
        self.assertNotEqual(frl.failure_key("Failed\n=== RUN   TestFoo/2\n    foo_test.go:9: no\n"),
                            frl.failure_key("Failed\n=== RUN   TestFoo/17\n    foo_test.go:9: no\n"))

    def test_uuids_generated_names_and_numbers_are_blanked_and_words_are_not(self):
        self.assertEqual(frl.failure_key('[FAILED] pod "pod-57f6a8b2-1c3d-4e5f-8a9b-0c1d2e3f4a5b" is not Running\n'
                                         "In [It] at: a/multivolume.go:504 @ t\n")[0], '[FAILED] pod "pod-…" is not Running')
        # (9d26 in the UUID looks like a generated suffix: the name must not run into the UUID)
        self.assertEqual(frl.blank('pod "pod-secrets-40616ee9-b2ea-47c1-9d26-eae2f2c890d6" is'), 'pod "pod-secrets-…" is')
        self.assertEqual(frl.blank("./hack/ginkgo-e2e.sh exited 1 on v1beta1 over HTTP2 from 10.64.1.23:8080"),
                         "./hack/ginkgo-e2e.sh exited N on v1beta1 over HTTP2 from N:N")
        # (an e2e namespace ends in a random number, and a generated suffix may be all digits)
        self.assertEqual({frl.blank(f"in namespace: job-{n}") for n in (7426, 2635, 932)}, {"in namespace: …"})
        self.assertEqual(frl.failure_key(nfs("pvc-tester-24567", 340)), frl.failure_key(nfs("pvc-tester-xjzjw", 340)))
        self.assertEqual(frl.blank("sig-release-1.38-blocking"), "sig-release-N-blocking")  # (a version is no suffix)
        self.assertEqual(frl.failure_key("[FAILED] failed to get logs from pod-subpath-test-dynamicpv-4wrr for "
                                         "test-container\nIn [It] at: a/b.go:1 @ t")[0],
                         "[FAILED] failed to get logs from … for test-container")
        self.assertEqual(frl.failure_key('[FAILED] persistentvolumeclaims "test-claim" is forbidden\nIn [It] at: '
                                         "a/b.go:1 @ t")[0], '[FAILED] persistentvolumeclaims "test-claim" is forbidden')

    def test_an_aggregate_whose_first_error_testgrid_cut_keys_as_that_error(self):
        # (apimachinery prints several errors as "[err1, err2]"; its "[" moves TestGrid's cut a byte back)
        tail = "\nExpected " + "v" * 100 + "\nIn [It] at: a/pod_level_resources_resize.go:802 @ t"
        for k in range(13):
            alone = f"[FAILED] failed to verify memory limit of cgroup{'s' * k} value: Told to stop trying after 5.001s."
            both = alone.replace("[FAILED] ", "[FAILED] [", 1) + ", failed to verify memory request]"
            with self.subTest(k=k):
                self.assertEqual(frl.failure_key(tg(alone + tail)), frl.failure_key(tg(both + tail)))
        # (where the count of merged runs before it moves the cut onto a character TestGrid drops whole, the
        # "[" takes a byte of that character: the cut is at the same place)
        alone = ("[FAILED] failed to verify memory limit of cgroups " + chr(0x1F600)
                 + "value: Told to stop trying after 5.001s.")
        both = alone.replace("[FAILED] ", "[FAILED] [", 1) + ", failed to verify memory request]"
        merged = [updater("0/3 runs passed: " + junit(line + tail)) for line in (alone, both)]
        self.assertLess(len(frl.testgrid_cut(merged[0])[0].encode()), 70)
        self.assertEqual(frl.failure_key(merged[0]), frl.failure_key(merged[1]))

    def test_what_comes_before_the_failure_does_not_count(self):
        # (TestGrid's count of the runs it merged, terminal colors, klog lines)
        self.assertEqual(frl.failure_key("3/3 runs passed: [FAILED] boom\nIn [It] at: a/b.go:1 @ t\n"),
                         frl.failure_key("[FAILED] boom\nIn [It] at: a/b.go:1 @ t\n"))
        sbs = ("[FAILED] \x1b[1m\x1b[38;5;9mSynchronizedBeforeSuite failed on Ginkgo parallel process #1\x1b[0m\n"
               + "s" * 60 + "\nIn [SynchronizedBeforeSuite] at: k8s.io/kubernetes/test/e2e/e2e.go:69 @ t\n")
        colored = frl.failure_key(tg(sbs))
        self.assertEqual(colored, ("[FAILED] SynchronizedBeforeSuite failed on Ginkgo …", "e2e.go"))
        self.assertEqual(frl.failure_key(tg(sbs.replace("\x1b", "�"))), colored)
        # (merged, the count takes some of the bytes TestGrid keeps: less of the line is left)
        self.assertEqual(frl.failure_key(updater("0/25 runs passed: " + junit(sbs))),
                         ("[FAILED] SynchronizedBeforeSuite …", "e2e.go"))
        klog = "W1029 12:34:51.163928   27792 prune.go:71] Deprecated: kubectl apply will no longer prune"
        self.assertEqual(frl.failure_key(klog + "\nerror: no objects passed to apply\nIn x.go:1\n"),
                         ("error: no objects passed to apply", "x.go"))

    def test_a_line_with_no_word_left_has_no_start(self):
        # (only "[FAILED]", numbers or names: unrelated failures would share it)
        loc = "\nIn [It] at: k8s.io/kubernetes/test/e2e/storage/utils.go:12 @ t\n"
        for line in ("[FAILED] ...\nPVC never bound", "[FAILED]:\nnode NotReady", "[FAILED] 404",
                     "[FAILED] 30s " + "q" * 200):
            with self.subTest(line=line):
                self.assertEqual(frl.failure_key(tg(line + loc))[0], "")
        self.assertEqual(frl.failure_key("[FAILED] FATAL ERROR" + loc)[0], "[FAILED] FATAL ERROR")
        self.assertEqual(frl.failure_key("[FAILED] 30s elapsed waiting" + loc)[0], "[FAILED] Ns elapsed waiting")

    def test_a_control_character_keeps_testgrids_cut_where_it_was(self):
        # (one of U+0080 to U+009F takes two bytes: as one space, it would move the "..." off byte 70)
        message = tg('[FAILED] pod "pod-xjzjw" logs: ' + chr(0x85) * 4 + "error reading /var/log/pods/x, retrying "
                     + "r" * 60 + chr(0x85) * 4 + "\nIn [It] at: k8s.io/kubernetes/test/e2e/node/pods.go:123 @ t\n")
        stored = frl.clean_text(message, 1 << 20)
        self.assertEqual(len(stored.encode()), len(message.encode()))
        self.assertIsNotNone(frl.testgrid_cut(stored))  # fails: unexpectedly None
        self.assertEqual(frl.failure_key(stored), ('[FAILED] pod "…" …', "pods.go"))

    def test_a_message_with_nothing_to_key_has_an_empty_start(self):
        klog = "W1029 12:34:51.163928   27792 prune.go:71] Deprecated: kubectl apply will no longer prune " + "p" * 200
        for message in ("", "Failed", "\n\n", "3/3 runs passed", tg(klog), tg("Failed" + "\n" * 64 + "y" * 100 + "\nx.go:1"),
                        tg("404 page not found " + "q" * 200 + "\nx.go:1"),
                        tg("[FAILED] " + "Q" * 200 + "\nIn [It] at: a/x.go:1")):  # (only "[FAILED]" is left)
            with self.subTest(message=message):
                self.assertEqual(frl.failure_key(message)[0], "")


def cell(test, message="[FAILED] boom\nIn [It] at: a/b.go:1 @ t\n"):
    return {"test": test, "status": "FAIL", "message": message}


class Archive:
    """A temporary archive of builds, each with the red cells given, and their index entries."""

    def __init__(self, root):
        self.root, self.now = root, time.time()
        self.rel = frl.new_run_dir(root, self.now)[1]

    def build(self, job, build, *tabs, age=3600, **fields):
        meta = dict({"job": job, "build": build, "query": f"b/logs/{job}", "started": self.now - age,
                     "created": self.now - age, "log": None, "podinfo": None,
                     "tabs": [{"dashboard": "sig-release-master-blocking", "tab": tab, "red_cells": cells}
                              for tab, cells in tabs]}, **fields)
        self.write(job, build, meta)
        return meta

    def write(self, job, build, meta):
        os.makedirs(os.path.join(self.root, self.rel, job, build), exist_ok=True)
        frl.write_json(os.path.join(self.root, self.rel, job, build, "meta.json"), meta)

    def entries(self):
        return frl.load_index(self.root, self.now)[0]

    def groups(self):
        return frl.recurring_failures(self.root, self.entries())

    def summary(self):
        return [(g["key"][0], len(g["builds"]), len(g["tests"]), len(g["tabs"])) for g in self.groups()]


class RecurringFailures(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.a = Archive(tmp.name)

    def test_builds_of_other_tests_and_tabs_that_failed_the_same_way_are_one_row(self):
        self.a.build("kind", "1", ("kind-master", [cell("t1", nfs("pvc-tester-xjzjw", 340))]))
        self.a.build("kind", "2", ("kind-master", [cell("t2", nfs("pvc-tester-8bcm8", 350))]))
        self.a.build("gce", "3", ("gce-master", [cell("t1", nfs("pvc-tester-4wrrz", 340))]))
        self.assertEqual(self.a.summary(), [('[FAILED] pod "…" …', 3, 2, 2)])  # fails: AttributeError
        g = self.a.groups()[0]
        self.assertEqual(g["tests"], {"t1": {("kind", "1"), ("gce", "3")}, "t2": {("kind", "2")}})
        self.assertEqual(g["newest"]["build"], "3")  # (all started at once: the highest build number)

    def test_one_test_on_two_tabs_or_two_tests_on_one_tab_count(self):
        self.a.build("j", "1", ("a", [cell("t")]), ("b", [cell("t")]))  # (one build, red on two tabs)
        self.a.build("j", "2", ("a", [cell("t")]))
        self.a.build("k", "3", ("c", [cell("u", "[FAILED] other\nx.go:1")]))
        self.a.build("k", "4", ("c", [cell("v", "[FAILED] other\nx.go:2")]))
        self.assertEqual(self.a.summary(), [("[FAILED] boom", 2, 1, 2), ("[FAILED] other", 2, 2, 1)])

    def test_one_build_or_one_test_on_one_tab_is_not_a_row(self):
        self.a.build("j", "1", ("a", [cell("t"), cell("u")]))  # (two tests, one build)
        self.a.build("k", "2", ("b", [cell("v", "[FAILED] once\nx.go:1")]))
        self.a.build("k", "3", ("b", [cell("v", "[FAILED] once\nx.go:1")]))  # (one test on one tab, twice)
        self.assertEqual(self.a.summary(), [])

    def test_rows_that_are_not_tests_and_cells_with_no_message_or_file_are_not_counted(self):
        # (each in two builds, on two tabs, with a message that names a Go file unless that is the point)
        boom = "[FAILED] boom\nIn [It] at: a/b.go:1 @ t\n"
        cases = [("j.Overall", boom), ("j.Pod", boom), ("kubetest.Test", boom), ("kubetest2.Up", boom),
                 ("Overall", "TestGrid could not read the build from GCS"), ("t", ""), ("u", None),
                 ("v", "[FAILED] Timed out after 1s"), ("w", "exit status 1"), ("x", "panic: test timed out after 10m0s"),
                 ("y", tg("404 page not found " + "q" * 200 + "\nIn [It] at: a/x.go:1 @ t"))]  # (a file, but no start)
        for n, (test, message) in enumerate(cases):
            for b in range(2):
                self.a.build("j", f"{n + 1}{b}", (f"tab{b}", [cell(test, message)]))
        self.assertEqual(len(self.a.entries()), 2 * len(cases))
        self.assertEqual(self.a.summary(), [])
        # (another job's row named like this one's is a test; a Go test needs no file: its name is in the key)
        self.a.build("k", "1", ("a", [cell("j.Overall", "[FAILED] x\nIn [It] at: a/c.go:1 @ t")]))
        self.a.build("k", "2", ("b", [cell("j.Overall", "[FAILED] x\nIn [It] at: a/c.go:1 @ t")]))
        self.a.build("g", "1", ("a", [cell("TestX", "Failed\n=== RUN   TestX\n")]))
        self.a.build("g", "2", ("b", [cell("TestX", "Failed\n=== RUN   TestX\n")]))
        self.assertEqual(self.a.summary(), [("=== RUN TestX", 2, 1, 2), ("[FAILED] x", 2, 1, 2)])

    def test_a_message_ending_in_ginkgos_note_counts_with_the_same_tests_failure(self):
        # (the note fills the end TestGrid keeps, so the message names no Go file)
        noted = tg("[FAILED] boom\n" + "x" * 200 + NOTE)
        self.assertEqual(frl.failure_key(noted), ("[FAILED] boom", ""))
        self.a.build("j", "1", ("a", [cell("t")]), age=7200)
        self.a.build("j", "2", ("b", [cell("t")]), age=7200)
        self.a.build("w", "3", ("c", [cell("t", noted)]))
        self.a.build("w", "4", ("c", [cell("u", noted)]))  # (another test: not counted)
        self.assertEqual(self.a.summary(), [("[FAILED] boom", 3, 1, 3)])
        self.assertEqual(self.a.groups()[0]["newest"]["build"], "3")
        # (with no note, or with another start, a message with no file is not counted)
        self.a.build("w", "5", ("d", [cell("t", "[FAILED] boom")]))
        self.a.build("w", "6", ("e", [cell("t", tg("[FAILED] other\n" + "x" * 200 + NOTE))]))
        self.assertEqual(self.a.summary(), [("[FAILED] boom", 3, 1, 3)])

    def test_a_narrow_failure_counts_only_for_one_test(self):
        cut_short = tg("[FAILED] error running /workspace/kubernetes/platforms/linux/amd64/kubectl --server=https://"
                       "10.0.0.1 exec pod -- ls " + "o" * 80 + "\nIn [It] at: k8s.io/kubernetes/test/e2e/framework/"
                       "kubectl/builder.go:97 @ t\n")
        self.a.build("j", "1", ("a", [cell("csi", cut_short)]))
        self.a.build("k", "2", ("b", [cell("cli", cut_short)]))
        self.a.build("g", "3", ("c", [cell("pkg/a", "Failed\n=== RUN   TestValidate/empty\n")]))
        self.a.build("g", "4", ("c", [cell("pkg/b", "Failed\n=== RUN   TestValidate/empty\n")]))
        self.assertEqual(self.a.summary(), [])  # (another test each time)
        self.a.build("j", "5", ("d", [cell("csi", cut_short)]))
        self.a.build("g", "6", ("e", [cell("pkg/a", "Failed\n=== RUN   TestValidate/empty\n")]))
        self.assertEqual(self.a.summary(), [("=== RUN TestValidate/empty", 2, 1, 2), ("[FAILED] error running …", 2, 1, 2)])

    def test_a_noted_message_two_failures_could_be_is_not_counted(self):
        for n, go_file in enumerate(("b.go", "c.go")):
            for b in range(2):
                self.a.build(f"j{n}", str(b), (f"tab{b}", [cell("t", f"[FAILED] boom\nIn [It] at: a/{go_file}:1 @ t\n")]))
        self.a.build("w", "9", ("c", [cell("t", tg("[FAILED] boom\n" + "x" * 200 + NOTE))]))
        self.assertEqual(self.a.summary(), [("[FAILED] boom", 2, 1, 2)] * 2)

    def test_a_mass_failure_is_not_counted(self):
        many = [cell(f"t{i:03d}") for i in range(frl.INDEX_TESTS + 1)]
        self.a.build("j", "1", ("a", many))
        self.a.build("j", "2", ("b", many))
        self.a.build("j", "3", ("c", many[:frl.INDEX_TESTS]))  # (as many as an entry lists: counted)
        self.a.build("j", "4", ("e", [cell("u")]))
        left_out = self.a.build("j", "6", ("g", [cell("w")]))
        left_out["tabs"][0]["red_cells_omitted"] = 7
        self.a.write("j", "6", left_out)
        self.assertEqual(self.a.summary(), [("[FAILED] boom", 2, frl.INDEX_TESTS + 1, 2)])  # (builds 3 and 4)

    def test_most_builds_first_then_the_newest(self):
        def failing(job, n, message, tests, age):
            for i in range(n):
                self.a.build(job, str(i), ("x", [cell(t, message) for t in tests]), ("y", [cell(tests[0], message)]),
                             age=age + i)
        failing("p", 2, "[FAILED] p\nx.go:1", ["a", "b", "c"], 7200)  # (more tests than r, but older)
        failing("q", 3, "[FAILED] q\nx.go:1", ["a"], 10800)  # (the oldest, in the most builds)
        failing("r", 2, "[FAILED] r\nx.go:1", ["a"], 3600)
        self.assertEqual(self.a.summary(), [("[FAILED] q", 3, 1, 2), ("[FAILED] r", 2, 1, 2), ("[FAILED] p", 2, 3, 2)])

    def test_a_meta_json_that_cannot_be_read_or_is_malformed_is_skipped(self):
        self.a.build("j", "1", ("a", [cell("t")]))
        self.a.build("j", "2", ("b", [cell("t")]))
        entries = self.a.entries()
        self.assertEqual(len(frl.recurring_failures(self.a.root, entries)), 1)
        odd = [{"tabs": "x"}, {"tabs": [7, {"red_cells": "x"}, {"red_cells": [7, {"test": 7, "message": "m"},
                                                                                {"test": "t", "message": "\x00"},
                                                                                {"test": "t", "message": 7}]}]},
               [], "x", None]
        for meta in odd:
            with self.subTest(meta=meta):
                self.assertEqual(list(frl.red_cells(meta)), [])
                self.a.write("j", "2", meta)
                self.assertEqual(frl.recurring_failures(self.a.root, entries), [])
        with open(os.path.join(self.a.root, self.a.rel, "j", "2", "meta.json"), "w") as f:
            f.write("{")
        self.assertEqual(frl.recurring_failures(self.a.root, entries), [])
        os.remove(os.path.join(self.a.root, self.a.rel, "j", "2", "meta.json"))
        self.assertEqual(frl.recurring_failures(self.a.root, entries), [])


class InIndex(unittest.TestCase):
    def index(self, a):
        frl.write_index(a.root, a.now)
        with open(os.path.join(a.root, "INDEX.md"), encoding="utf-8") as f:
            return f.read()

    def section(self, a):
        return self.index(a).split("## Failures on more than one test or tab")[1].split("\n## ")[0]

    def rows(self, section):
        return [line for line in section.splitlines() if line.startswith("| ") and line[2:3].isdigit()]

    def test_index_lists_them_before_the_builds_and_says_how_they_are_grouped(self):
        with tempfile.TemporaryDirectory() as root:
            a = Archive(root)
            a.build("ci-kubernetes-e2e-kind", "1", ("kind-master", [cell("t1", nfs("pvc-tester-xjzjw", 340))]))
            a.build("ci-kubernetes-e2e-kind", "2", ("kind-master", [cell("t1", nfs("pvc-tester-8bcm8", 340))]),
                    age=5400)
            a.build("ci-kubernetes-e2e-gci-gce", "3", ("gce", [cell("t2", nfs("pvc-tester-4wrrz", 350))]), age=7200)
            text = self.index(a)
            when = frl.iso(a.now - 3600)[:16].replace("T", " ")
        self.assertIn("## Failures on more than one test or tab", text)  # fails: not in it
        self.assertLess(text.index("## Failures on more than one test or tab"), text.index("## Builds from the last"))
        section = text.split("## Failures on more than one test or tab")[1].split("\n## ")[0]
        self.assertIn("| Builds | Red tests | Tabs | Failure | Newest (UTC) |", section)
        self.assertIn('| 3 | t1 (+1) | blocking#gce<br>blocking#kind-master | \\[FAILED\\] pod "…" … '
                      f"(persistent\\_volumes.go) | {when} [ci-kubernetes-e2e-kind 1](https://prow.k8s.io/view/gs/"
                      "b/logs/ci-kubernetes-e2e-kind/1) |", section)
        self.assertIn(f"more than {frl.INDEX_TESTS} red tests or with red cells left out.", section)
        self.assertIn("Most builds first, the newest first among equals.", section)

    def test_a_row_shows_a_test_of_the_build_it_links_and_cuts_long_text_in_the_middle(self):
        long_test = "Kubernetes e2e suite.[It] [sig-x] " + "w" * 100 + " should end like this"
        long_head = "[FAILED] " + "h" * 116 + "\nIn [It] at: a/x.go:1 @ t"
        with tempfile.TemporaryDirectory() as root:
            a = Archive(root)
            a.build("j", "1", ("p", [cell("z-old")]), age=7200)
            a.build("j", "2", ("q", [cell("z-old")]), age=7200)
            a.build("j", "3", ("p", [cell("a-new")]))  # (the newest, with the test in the fewest builds)
            a.build("k", "1", ("p", [cell(long_test, long_head)]), age=9000)
            a.build("k", "2", ("q", [cell(long_test, long_head)]), age=9000)
            rows = self.rows(self.section(a))
        self.assertEqual(len(rows), 2, rows)
        self.assertIn("| a-new (+1) |", rows[0])
        name, failure = rows[1].split(" | ")[1], rows[1].split(" | ")[3]
        self.assertNotIn("Kubernetes e2e suite", name)
        self.assertNotIn("(+", name)  # (one test)
        self.assertTrue(name.startswith("\\[sig-x\\] www") and name.endswith("should end like this"), name)
        self.assertLessEqual(len(name.replace("\\", "")), 90)
        head = failure.removesuffix(" (x.go)").replace("\\", "")
        self.assertIn("…", head)
        self.assertLessEqual(len(head), 120)

    def test_text_from_testgrid_cannot_make_markup(self):
        with tempfile.TemporaryDirectory() as root:
            a = Archive(root)
            for i, tab in enumerate(("a|b", "c")):
                a.build("j", str(i), (tab, [cell(f"<b>t</b>|`x`{i}", "[x](y) <img src=z> | `q`\nIn [It] at: a/b.go:1")]))
            section = self.section(a)
        row = next(line for line in section.splitlines() if line.startswith("| 2 |"))
        cells = row.strip("|").split(" | ")
        self.assertEqual(len(cells), 5, row)  # (no pipe of TestGrid's made one more)
        for text in cells[:4]:  # (the last links the newest build)
            self.assertIsNone(re.search(r"(?<!\\)[<>`\[\]|]", text.replace("<br>", "")), text)

    def test_no_such_failure_no_section(self):
        with tempfile.TemporaryDirectory() as root:
            a = Archive(root)
            a.build("j", "1", ("a", [cell("t")]))
            self.assertNotIn("## Failures on more than one test or tab", self.index(a))

    def test_at_most_recurring_rows_says_how_many_and_only_the_last_days(self):
        for extra in (1, 0):  # (one more failure than rows, then as many)
            with self.subTest(extra=extra), tempfile.TemporaryDirectory() as root:
                a = Archive(root)
                for i in range(frl.RECURRING_ROWS + extra):
                    for b in range(2):
                        a.build(f"j{i:02d}", str(b),
                                (f"t{b}", [cell("t", f"[FAILED] {chr(97 + i)}\nIn [It] at: a/b.go:1")]))
                old = 86400 * (frl.report.HEAT_DAYS + 1)
                for b in range(5):
                    a.build("old", str(b), (f"t{b}", [cell("t", "[FAILED] old\nIn [It] at: a/b.go:1")]), age=old)
                section = self.section(a)
                self.assertEqual(len(self.rows(section)), frl.RECURRING_ROWS)
                self.assertNotIn("\\[FAILED\\] old", section)
                if extra:
                    self.assertNotIn(f"\\[FAILED\\] {chr(97 + frl.RECURRING_ROWS)} ", section)  # (it sorts last)
                    self.assertIn(f"{frl.RECURRING_ROWS + 1} failures in all; the {frl.RECURRING_ROWS} in the most "
                                  "builds are listed, the newest first among equals.", section)
                else:
                    self.assertIn("Most builds first, the newest first among equals.", section)


if __name__ == "__main__":
    unittest.main()
