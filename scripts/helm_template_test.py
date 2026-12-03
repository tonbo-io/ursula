#!/usr/bin/env python3
import json
import os
import re
import subprocess
import tempfile
import tomllib
import unittest


# Every install names its deployment: the chart refuses to render without it.
NAMED = ("--set", "server.clusterId=test")


def render_config(*values: str) -> str:
    rendered = render_chart(*values)
    match = re.search(r"cat > \"\$\{config_path\}\" <<EOF\n(?P<config>.*?)\n    EOF", rendered, re.S)
    if not match:
        raise AssertionError("could not find generated Ursula config in helm output")
    config = match.group("config")
    assert_server_accepts(config)
    return config


def assert_server_accepts(config: str) -> None:
    """The server's rules (`ursula-config` validation): a config with
    `[[raft.peers]]` must set `server.cluster_id`, and with
    `server.cluster_listen` every peer needs a `client_url`."""
    parsed = tomllib.loads(config)
    peers = parsed.get("raft", {}).get("peers", [])
    if peers:
        if not parsed.get("server", {}).get("cluster_id"):
            raise AssertionError("a config with [[raft.peers]] renders no server.cluster_id")
    if parsed.get("server", {}).get("cluster_listen"):
        for peer in peers:
            if not peer.get("client_url"):
                raise AssertionError(f"peer {peer['node_id']} renders no client_url with server.cluster_listen")


def documents(rendered: str, kind: str) -> dict[str, str]:
    """Map each rendered resource of ``kind`` to its manifest text by name."""
    found: dict[str, str] = {}
    for document in re.split(r"^---$", rendered, flags=re.M):
        if not re.search(rf"^kind: {kind}$", document, re.M):
            continue
        name = re.search(r"^metadata:\n(?:[ \t].*\n)*? {2}name: (?P<name>\S+)$", document, re.M)
        found[name.group("name") if name else ""] = document
    return found


def service_ports(document: str) -> list[tuple[str, int]]:
    return [
        (name, int(port))
        for name, port in re.findall(r"^ {4}- name: (\S+)\n {6}port: (\d+)$", document, re.M)
    ]


def render_chart(*values: str) -> str:
    return subprocess.check_output(["helm", "template", "test", "charts/ursula", *values], text=True)


def deployment_contract_values() -> tuple[str, ...]:
    return (
        "--namespace",
        "ursula",
        "--set",
        "deploymentContract.expectedNamespace=ursula",
        "--set",
        "deploymentContract.serverServiceAccountName=ursula-storage",
        "--set",
        "deploymentContract.serverRoleArn=arn:aws:iam::123456789012:role/server",
        "--set",
        "deploymentContract.serverS3Prefix=server-data",
        "--set",
        "serviceAccount.name=ursula-storage",
        "--set",
        "serviceAccount.annotations.eks\\.amazonaws\\.com/role-arn=arn:aws:iam::123456789012:role/server",
        "--set",
        "s3.prefix=server-data",
    )


def hook_annotations(rendered: str) -> dict[tuple[str, str], dict[str, str]]:
    """Map every rendered Helm hook to its own ``helm.sh/*`` annotations.

    Keyed by ``(kind, metadata.name)`` so a caller asserts per resource. A
    substring search over the whole render cannot do that: it passes as soon as
    any single resource carries the expected annotation, which is how a hook
    group can be half-configured and still look green.

    Stdlib only, deliberately. CI runs this file with a bare ``python3`` and
    installs nothing, so a YAML parser is not available to assume.
    """
    resources: dict[tuple[str, str], dict[str, str]] = {}
    for document in re.split(r"^---$", rendered, flags=re.M):
        kind = re.search(r"^kind: (?P<kind>\S+)$", document, re.M)
        metadata = re.search(r"^metadata:\n(?P<block>(?:[ \t].*\n?)*)", document, re.M)
        if not kind or not metadata:
            continue
        block = metadata.group("block")
        annotations = dict(re.findall(r'^ {4}"(helm\.sh/[^"]+)": (.+)$', block, re.M))
        if "helm.sh/hook" not in annotations:
            continue
        name = re.search(r"^ {2}name: (?P<name>\S+)$", block, re.M)
        resources[(kind.group("kind"), name.group("name") if name else "")] = annotations
    return resources


class HelmTemplateConfigTest(unittest.TestCase):
    def test_matching_deployment_contract_renders(self) -> None:
        render_chart(*NAMED, *deployment_contract_values())

    def test_deployment_contract_rejects_namespace_drift(self) -> None:
        values = list(deployment_contract_values())
        values[1] = "another-namespace"

        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, *values],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            'deploymentContract expected namespace "ursula", but Helm is rendering namespace "another-namespace"',
            result.stderr,
        )

    def test_deployment_contract_rejects_role_drift(self) -> None:
        values = list(deployment_contract_values())
        role_index = values.index("serviceAccount.annotations.eks\\.amazonaws\\.com/role-arn=arn:aws:iam::123456789012:role/server")
        values[role_index] = "serviceAccount.annotations.eks\\.amazonaws\\.com/role-arn=arn:aws:iam::123456789012:role/wrong"

        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, *values],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            "deploymentContract serverRoleArn does not match serviceAccount.annotations[eks.amazonaws.com/role-arn]",
            result.stderr,
        )

    def test_statefulset_rolls_with_rolling_update_under_parallel_management(self) -> None:
        # The policy is pinned: a fresh cluster forms only once every pod is
        # up and a listener move recreates every pod at once, and OrderedReady
        # would create one at a time, each waiting for a readiness that needs
        # the others. RollingUpdate is all that rolls a voter, and readiness is
        # all that paces it. The partition is rendered: without rollingUpdate
        # the controller recreates a missing pod below the count of
        # old-revision pods at the old revision, and under Parallel deletes it
        # again at once while it is unready, in a loop.
        for name, values in {
            "one voter": ("--set", "server.replicaCount=1"),
            "three voters": (),
            "five voters": ("--set", "server.replicaCount=5"),
        }.items():
            with self.subTest(name=name):
                rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", *values)
                statefulset = documents(rendered, "StatefulSet")["test-ursula"]
                self.assertIn(
                    "  podManagementPolicy: Parallel\n",
                    statefulset,
                )
                self.assertIn(
                    "  updateStrategy:\n    type: RollingUpdate\n    rollingUpdate:\n"
                    "      partition: 0\n      maxUnavailable: 1\n  selector:",
                    statefulset,
                )
                self.assertIn(
                    "readinessProbe:\n            httpGet:\n              path: /__ursula/ready\n"
                    "              port: client\n            periodSeconds: 5\n            timeoutSeconds: 2\n",
                    statefulset,
                )

    def test_chart_renders_no_startup_ownership_or_rollout_machinery(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "gateway.enabled=true",
                                "--set", "server.networkPolicy.enabled=true",
                                "--set", "server.scaleCheck.enabled=false")
        # No hook, Job, RBAC or ConfigMap besides the entrypoint's.
        self.assertEqual(hook_annotations(rendered).keys(), {("Pod", "test-ursula-wait-ready")})
        for kind in ("Job", "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"):
            with self.subTest(kind=kind):
                self.assertEqual(documents(rendered, kind), {})
        self.assertEqual(list(documents(rendered, "ConfigMap")), ["test-ursula"])
        for removed in (
            "rollout-state",
            "URSULA_START_MAINTENANCE_DRAINED",
            "URSULA_STARTUP_",
            "physical-instance",
            "board_asset_tag",
            "startup-api",
            "serviceAccountToken",
            "-maintenance",
            "OnDelete",
        ):
            with self.subTest(removed=removed):
                self.assertNotIn(removed, rendered)

    def test_scale_check_hook_renders_before_upgrades_and_rollbacks(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.replicaCount=5",
                                "--set", "server.scaleCheck.kubectlImage.tag=9.9.9")
        name = "test-ursula-scale-check"
        hooks = hook_annotations(rendered)
        for kind in ("ServiceAccount", "Role", "RoleBinding", "ConfigMap", "Job"):
            with self.subTest(kind=kind):
                self.assertEqual(hooks[(kind, name)]["helm.sh/hook"], "pre-upgrade,pre-rollback")
        self.assertEqual(hooks[("Job", name)]["helm.sh/hook-weight"], '"0"')
        self.assertEqual(hooks[("Role", name)]["helm.sh/hook-weight"], '"-10"')
        # Two permissions: get this release's StatefulSet, and get or
        # delete the volumes a raise starts.
        role = documents(rendered, "Role")[name]
        self.assertIn(
            "rules:\n  # The live replica count, of this release's StatefulSet only.\n"
            '  - apiGroups: ["apps"]\n    resources: ["statefulsets"]\n'
            '    resourceNames: ["test-ursula"]\n    verbs: ["get"]\n',
            role,
        )
        self.assertEqual(role.count("verbs:"), 2)
        job = documents(rendered, "Job")[name]
        self.assertIn('image: "alpine/k8s:9.9.9"', job)
        self.assertIn(f"serviceAccountName: {name}\n", job)
        self.assertIn(
            "      labels:\n        app.kubernetes.io/name: ursula-scale-check\n"
            "        app.kubernetes.io/instance: test\n        app.kubernetes.io/component: scale-check\n",
            job,
        )
        # The hook's manifest lists the new count's nodes on their client plane.
        manifest = json.loads(re.search(
            r"  cluster-manifest\.json: \|\n(?P<json>(?: {4}.*\n)+)", documents(rendered, "ConfigMap")[name]
        ).group("json"))
        self.assertEqual([node["id"] for node in manifest["nodes"]], [1, 2, 3, 4, 5])
        self.assertTrue(manifest["nodes"][4]["client_url"].endswith(":4437"))
        self.assertNotIn(name, render_chart(*NAMED, "--set", "s3.bucket=bkt",
                                            "--set", "server.scaleCheck.enabled=false"))

    def run_scale_check(
        self,
        desired: int,
        live: str,
        pvcs: tuple[str, ...] = (),
        vacant_exits: dict[int, int] | None = None,
        terminating_gets: int = 1,
    ) -> tuple[subprocess.CompletedProcess, list[str]]:
        """Runs the hook's script with a kubectl that answers `live` replicas
        (empty: no StatefulSet) and lists the PVCs of `pvcs`, and an ursulactl
        whose `verify-vacant --node N` exits `vacant_exits[N]` (0 when absent).
        A deleted PVC still answers the next `terminating_gets` gets, as a
        claim does until its protection finalizer is removed. Answers the
        result and every ursulactl, kubectl delete and sleep call, in order."""
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", f"server.replicaCount={desired}")
        configmap = documents(rendered, "ConfigMap")["test-ursula-scale-check"]
        body = re.search(r"  scale-check\.sh: \|\n(?P<script>(?: {4}.*\n)+)", configmap).group("script")
        script = "".join(line[4:] + "\n" for line in body.splitlines())
        exits = " ".join(f"{node}={code}" for node, code in (vacant_exits or {}).items())
        with tempfile.TemporaryDirectory() as tools:
            calls = os.path.join(tools, "calls")
            kubectl = (
                "#!/bin/sh\n"
                f'case "$*" in\n'
                f"  *statefulset*) printf '%s' '{live}' ;;\n"
                f'  *"get persistentvolumeclaim"*)\n'
                f'    for pvc in {" ".join(pvcs)}; do\n'
                f'      case "$*" in *" $pvc "*)\n'
                f'        if [ -f "{tools}/deleted-$pvc" ]; then\n'
                f'          left="$(cat "{tools}/deleted-$pvc")"\n'
                f'          [ "$left" -gt 0 ] || exit 0\n'
                f'          echo $((left - 1)) > "{tools}/deleted-$pvc"\n'
                f"        fi\n"
                f'        printf "persistentvolumeclaim/%s" "$pvc" ;;\n'
                f"      esac\n"
                f"    done ;;\n"
                f'  *"delete persistentvolumeclaim"*)\n'
                f'    echo "kubectl $*" >> "{calls}"\n'
                f'    for pvc in {" ".join(pvcs)}; do\n'
                f'      case "$*" in *" $pvc "*) echo {terminating_gets} > "{tools}/deleted-$pvc" ;; esac\n'
                f"    done ;;\n"
                f"esac\n"
            )
            # The wait for a deleted claim to go sleeps between its gets.
            sleep = f'#!/bin/sh\necho "sleep $*" >> "{calls}"\n'
            ursulactl = (
                "#!/bin/sh\n"
                f'echo "ursulactl $*" >> "{calls}"\n'
                f'if [ "$2" = verify-vacant ]; then\n'
                f'  for pair in {exits}; do\n'
                f'    case "$*" in *"--node ${{pair%%=*}}"*) exit "${{pair#*=}}" ;; esac\n'
                f"  done\n"
                f"fi\n"
            )
            for tool, text in (("kubectl", kubectl), ("ursulactl", ursulactl), ("sleep", sleep)):
                path = os.path.join(tools, tool)
                with open(path, "w") as stub:
                    stub.write(text)
                os.chmod(path, 0o755)
            result = subprocess.run(
                ["/bin/sh", "-c", script],
                env={**os.environ, "PATH": f"{tools}:{os.environ['PATH']}"},
                capture_output=True,
                text=True,
            )
            called = []
            if os.path.exists(calls):
                with open(calls) as recorded:
                    called = [line.strip() for line in recorded if line.strip()]
        return result, called

    def test_scale_check_passes_an_unchanged_count_and_refuses_a_raise_from_one(self) -> None:
        for desired, live in ((3, ""), (3, "3"), (5, "5"), (1, "1")):
            with self.subTest(desired=desired, live=live):
                result, called = self.run_scale_check(desired, live)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(called, [])
        result, called = self.run_scale_check(3, "1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("never grows", result.stderr)
        self.assertEqual(called, [])

    def test_scale_check_verifies_every_id_a_count_change_drops_or_starts(self) -> None:
        manifest = "--config /etc/ursula/scale-check/cluster-manifest.json"
        result, called = self.run_scale_check(3, "5")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(called, [f"ursulactl node verify-removed {manifest} --node 4 --node 5"])
        # A raise with no volume left waits for each started id to be
        # joinable, and touches no volume.
        result, called = self.run_scale_check(5, "3")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(called, [f"ursulactl node verify-joinable {manifest} --timeout-secs 200 --node 4 --node 5"])

    def test_a_raise_deletes_only_a_vacant_ids_volume_and_keeps_a_live_ones(self) -> None:
        manifest = "--config /etc/ursula/scale-check/cluster-manifest.json"
        joinable = f"ursulactl node verify-joinable {manifest} --timeout-secs 200 --node 4 --node 5"
        vacant = lambda node: f"ursulactl node verify-vacant {manifest} --timeout-secs 30 --node {node}"
        # Node 4's volume is a removed life's: deleted. Node 5's is its
        # own, kept: a scale-down that skipped the hook comes back on it.
        result, called = self.run_scale_check(
            5, "3", pvcs=("raft-data-test-ursula-3", "raft-data-test-ursula-4"), vacant_exits={4: 0, 5: 3}
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(called, [
            joinable,
            vacant(4),
            'kubectl --namespace default delete persistentvolumeclaim raft-data-test-ursula-3 --wait=false',
            # The deleted claim is still there, terminating, at the first get:
            # the hook waits until it is gone before it goes on.
            "sleep 1",
            vacant(5),
        ])
        # A claim still there after the bound refuses the raise, naming it.
        result, called = self.run_scale_check(
            5, "3", pvcs=("raft-data-test-ursula-3",), vacant_exits={4: 0}, terminating_gets=1000
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("raft-data-test-ursula-3 is still there 60 seconds after its delete", result.stderr)
        self.assertEqual(called[:3], [
            joinable,
            vacant(4),
            'kubectl --namespace default delete persistentvolumeclaim raft-data-test-ursula-3 --wait=false',
        ])
        self.assertEqual(called[3:], ["sleep 1"] * 60)
        # Any other answer refuses the raise and names the volume, deleting
        # nothing.
        result, called = self.run_scale_check(5, "3", pvcs=("raft-data-test-ursula-4",), vacant_exits={5: 2})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("raft-data-test-ursula-4", result.stderr)
        self.assertEqual(called, [joinable, vacant(5)])

    def test_scale_check_may_delete_only_the_volumes_a_raise_starts(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.replicaCount=5")
        role = documents(rendered, "Role")["test-ursula-scale-check"]
        self.assertIn(
            '  - apiGroups: [""]\n    resources: ["persistentvolumeclaims"]\n    resourceNames:\n'
            '      - "raft-data-test-ursula-3"\n      - "raft-data-test-ursula-4"\n'
            '    verbs: ["get", "delete"]\n',
            role,
        )
        # A raise starts from 3 pods, so it never starts a meta voter's
        # ordinal, and no count below 4 starts any. An empty resourceNames
        # would grant every volume.
        for count in ("1", "3"):
            role = documents(render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", f"server.replicaCount={count}"),
                             "Role")["test-ursula-scale-check"]
            self.assertNotIn("persistentvolumeclaims", role)

    def test_removed_rollout_values_are_refused(self) -> None:
        # The schema refuses every removed value, so an old values file fails
        # at render instead of silently losing its strategy or its hooks.
        for removed, key in (
            ("server.updateStrategy=OnDelete", "updateStrategy"),
            ("server.updateStrategy=RollingUpdate", "updateStrategy"),
            ("server.podManagementPolicy=OrderedReady", "podManagementPolicy"),
            ("server.podManagementPolicy=Parallel", "podManagementPolicy"),
            ("server.probes.readiness.enabled=false", "enabled"),
            ("server.onDeleteMigration.enabled=false", "onDeleteMigration"),
            ("server.onDeleteMigration.image.tag=v1.33.3", "onDeleteMigration"),
            ("server.startupOwnership.enabled=true", "startupOwnership"),
            ("server.gracefulRollout.enabled=true", "gracefulRollout"),
            ("server.gracefulRollout.maintenanceReservation=true", "gracefulRollout"),
            ("server.gracefulRollout.kubectlImage.tag=1.33.3", "gracefulRollout"),
        ):
            with self.subTest(removed=removed):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                     "--set", removed],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(key, result.stderr)

    def test_removed_membership_values_are_refused(self) -> None:
        # Data groups take the seed rule's voters and initializer, so the
        # schema refuses the values that once chose who initializes.
        for removed, key in (
            ("raft.initMembership=true", "initMembership"),
            ("raft.initMembershipPerGroup=true", "initMembershipPerGroup"),
        ):
            with self.subTest(removed=removed):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                     "--set", removed],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(key, result.stderr)
        config = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))
        self.assertNotIn("init_membership", config["raft"])
        self.assertNotIn("init_membership_per_group", config["raft"])

    def test_pod_disruption_budget_allows_at_most_one_disruption(self) -> None:
        # Each data group has three voters at most, so two disruptions can
        # take two of a group's voters at any replica count.
        for replicas in ("3", "5"):
            with self.subTest(replicas=replicas):
                rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt",
                                        "--set", f"server.replicaCount={replicas}")
                pdb = documents(rendered, "PodDisruptionBudget")["test-ursula"]
                self.assertIn("  maxUnavailable: 1\n", pdb)
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                     "--set", f"server.replicaCount={replicas}",
                     "--set", "server.podDisruptionBudget.maxUnavailable=2"],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("maxUnavailable", result.stderr)

    def test_replica_count_is_one_or_three_and_more(self) -> None:
        # The meta group places every group, so any count from 3 renders:
        # four pods list four peers and the readiness test names no group
        # count. Two pods tolerate no node loss and are refused.
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.replicaCount=4")
        config = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt",
                                             "--set", "server.replicaCount=4"))
        self.assertEqual([peer["node_id"] for peer in config["raft"]["peers"]], [1, 2, 3, 4])
        self.assertIn("  maxUnavailable: 1\n", documents(rendered, "PodDisruptionBudget")["test-ursula"])
        test_pod = documents(rendered, "Pod")["test-ursula-wait-ready"]
        self.assertIn("        - wait-ready\n", test_pod)
        self.assertNotIn("expected-groups", test_pod)
        for replicas, reason in (("2", "tolerates no node loss"), ("0", "replicaCount")):
            with self.subTest(replicas=replicas):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                     "--set", f"server.replicaCount={replicas}"],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)

    def test_every_deployment_role_uses_the_unified_ursula_binary(self) -> None:
        rendered = render_chart(*NAMED, 
            "--set",
            "gateway.enabled=true",
        )

        self.assertNotIn("/usr/local/bin/ursulagw", rendered)
        self.assertIn("- /usr/local/bin/ursula\n          args:\n            - gateway", rendered)
        self.assertIn(
            'exec /usr/local/bin/ursula server --config "${config_path}"',
            rendered,
        )

    def test_gateway_can_prefer_same_zone_service_endpoints(self) -> None:
        rendered = render_chart(*NAMED, 
            "--set",
            "s3.bucket=bkt",
            "--set",
            "gateway.service.trafficDistribution=PreferSameZone",
        )

        gateway_service = re.search(
            r"kind: Service\nmetadata:\n  name: test-ursula-gateway\n.*?"
            r"spec:\n(?P<spec>.*?)(?:\n---|\Z)",
            rendered,
            re.S,
        )
        self.assertIsNotNone(gateway_service)
        self.assertIn(
            'trafficDistribution: "PreferSameZone"',
            gateway_service.group("spec"),
        )

    def test_gateway_drains_after_a_pre_stop_delay_within_its_grace_period(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt")
        gateway = documents(rendered, "Deployment")["test-ursula-gateway"]
        self.assertIn("      terminationGracePeriodSeconds: 60\n", gateway)
        self.assertIn(
            "          lifecycle:\n            preStop:\n              exec:\n"
            "                command:\n                  - /bin/sleep\n                  - \"10\"\n",
            gateway,
        )
        self.assertIn('- --graceful-shutdown-timeout\n            - "45"', gateway)
        # 0 renders no hook.
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "gateway.preStopDelaySeconds=0")
        self.assertNotIn("preStop:", documents(rendered, "Deployment")["test-ursula-gateway"])
        # A drain the grace period does not cover would be killed.
        for values in (
            ("--set", "gateway.gracefulShutdownTimeoutSeconds=3600"),
            ("--set", "gateway.preStopDelaySeconds=15"),
            ("--set", "gateway.terminationGracePeriodSeconds=55"),
        ):
            with self.subTest(values=values):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt", *values],
                    text=True,
                    capture_output=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("gateway.terminationGracePeriodSeconds", result.stderr)
        render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "gateway.preStopDelaySeconds=14")

    def test_gateway_omits_empty_traffic_distribution(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt")

        self.assertNotIn("trafficDistribution:", rendered)

    def test_gateway_passes_the_upstream_tcp_user_timeout(self) -> None:
        flag = '- --upstream-tcp-user-timeout\n            - "{}"'
        self.assertIn(flag.format(5), render_chart(*NAMED, "--set", "s3.bucket=bkt"))
        self.assertIn(
            flag.format(30),
            render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "gateway.upstreamTcpUserTimeoutSeconds=30"),
        )
        # The gateway refuses 0, so the chart does too.
        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
             "--set", "gateway.upstreamTcpUserTimeoutSeconds=0"],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(result.returncode, 0)

    def test_gateway_body_budget_is_rendered_only_when_set_and_must_hold_the_limit(self) -> None:
        # Unset, the flag is not rendered: a gateway before 0.7.6 exits on it.
        self.assertNotIn("--body-budget-bytes", render_chart(*NAMED, "--set", "s3.bucket=bkt"))
        limit = (*NAMED, "--set", "s3.bucket=bkt", "--set", "gateway.maxRequestBodyBytes=33554432")
        self.assertIn(
            '- --body-budget-bytes\n            - "67108864"',
            render_chart(*limit, "--set", "gateway.bodyBudgetBytes=67108864"),
        )
        # Set, a budget that cannot hold a body at the limit beside the 32 MiB
        # headroom makes the gateway exit at startup, so the chart refuses it.
        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *limit, "--set", "gateway.bodyBudgetBytes=67108863"],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("gateway.bodyBudgetBytes", result.stderr)
        # A limit above the protocol's makes the gateway exit at startup.
        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
             "--set", "gateway.maxRequestBodyBytes=33554433"],
            text=True,
            capture_output=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("maxRequestBodyBytes", result.stderr)

    def test_snapshot_prefix_follows_the_servers_rule(self) -> None:
        # The schema accepts exactly what the server's `SnapshotPrefix`
        # accepts: every leading and trailing '/' trimmed, then components
        # separated by single '/'s, none of them '.' or '..'.
        for prefix in ("snapshots", "/snapshots/", "a/b", "//a", "a//", ".hidden", "..x"):
            config = render_config(
                *NAMED, "--set", "s3.bucket=bkt", "--set", "snapshotStore.backend=s3",
                "--set-string", f"snapshotStore.prefix={prefix}",
            )
            self.assertIn(f"s3_prefix = {json.dumps(prefix)}", config)
        for prefix in ("", "/", ".", "..", "./a", "a/.", "a/../b", "a//b", " snapshots", "snap*"):
            result = subprocess.run(
                ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                 "--set", "snapshotStore.backend=s3", "--set-string", f"snapshotStore.prefix={prefix}"],
                text=True,
                capture_output=True,
            )
            self.assertNotEqual(result.returncode, 0, prefix)
            self.assertIn("prefix", result.stderr, prefix)

    def test_admin_plane_defaults_to_loopback(self) -> None:
        config = render_config(*NAMED, "--set", "s3.bucket=bkt")

        self.assertEqual(tomllib.loads(config)["server"]["admin_listen"], "127.0.0.1:4438")

    def test_admin_plane_can_bind_for_trusted_in_cluster_operator(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "s3.bucket=bkt",
            "--set",
            "server.adminListen=0.0.0.0:4438",
        )

        self.assertEqual(tomllib.loads(config)["server"]["admin_listen"], "0.0.0.0:4438")

    def test_cluster_plane_listens_on_its_own_port_by_default(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt")
        config = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))
        host = "test-ursula-{}.test-ursula-headless.default.svc.cluster.local"

        self.assertEqual(config["server"]["listen"], "0.0.0.0:4437")
        self.assertEqual(config["server"]["cluster_listen"], "0.0.0.0:4439")
        self.assertEqual(
            [(peer["url"], peer["client_url"]) for peer in config["raft"]["peers"]],
            [(f"http://{host.format(i)}:4439", f"http://{host.format(i)}:4437") for i in range(3)],
        )
        services = documents(rendered, "Service")
        self.assertEqual(service_ports(services["test-ursula"]), [("client", 4437)])
        self.assertEqual(
            service_ports(services["test-ursula-headless"]), [("client", 4437), ("cluster", 4439)]
        )
        self.assertIn(
            "- name: cluster\n              containerPort: 4439\n",
            documents(rendered, "StatefulSet")["test-ursula"],
        )
        # http_url is the Raft address, and ursulactl reads readiness on
        # the client plane.
        manifest = re.search(r"cluster-manifest\.json: \|\n(?P<json>(?: {4}.*\n)+)", rendered)
        nodes = json.loads(manifest.group("json"))["nodes"]
        self.assertEqual(
            [(node["http_url"], node["client_url"]) for node in nodes],
            [(f"http://{host.format(i)}:4439", f"http://{host.format(i)}:4437") for i in range(3)],
        )
        # The gateway is a client: its upstreams stay on the client port, so
        # a leader redirect names one of them.
        for i in range(3):
            self.assertIn(f"- \"http://{host.format(i)}:4437\"", rendered)

    def test_cluster_plane_can_share_the_client_port(self) -> None:
        values = (*NAMED, "--set", "s3.bucket=bkt", "--set", "server.clusterListen=false")
        rendered = render_chart(*values)
        config = tomllib.loads(render_config(*values))

        self.assertNotIn("cluster_listen", config["server"])
        for peer in config["raft"]["peers"]:
            self.assertTrue(peer["url"].endswith(":4437"), peer)
            self.assertNotIn("client_url", peer)
        services = documents(rendered, "Service")
        self.assertEqual(service_ports(services["test-ursula-headless"]), [("client", 4437)])
        self.assertNotIn("name: cluster", documents(rendered, "StatefulSet")["test-ursula"])

    def test_cluster_port_must_differ_from_the_client_and_admin_ports(self) -> None:
        for port, message in (
            ("4437", "must differ from server.ports.client"),
            ("4438", "must differ from the server.adminListen port"),
        ):
            with self.subTest(port=port):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
                     "--set", f"server.ports.cluster={port}"],
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)
        # A shared port has no cluster port to collide.
        render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.clusterListen=false",
                     "--set", "server.ports.cluster=4437")

    def test_peers_and_manifest_agree_on_the_peer_host(self) -> None:
        # A long fullname makes the headless Service name truncate, and a
        # custom domain replaces cluster.local. The Helm test manifest's
        # http_url names each node as its peers' [[raft.peers]] urls do.
        fullname = "u" * 58
        values = (
            *NAMED, "--set", "s3.bucket=bkt", "--set", "global.clusterDomain=corp.example",
            "--set", f"fullnameOverride={fullname}",
        )
        rendered = render_chart(*values)
        peers = [peer["url"] for peer in tomllib.loads(render_config(*values))["raft"]["peers"]]
        manifest = re.search(r"cluster-manifest\.json: \|\n(?P<json>(?: {4}.*\n)+)", rendered)
        self.assertEqual([node["http_url"] for node in json.loads(manifest.group("json"))["nodes"]], peers)
        self.assertTrue(all(".svc.corp.example:" in url for url in peers))

    def test_network_policy_is_off_by_default(self) -> None:
        self.assertNotIn("test-ursula", documents(render_chart(*NAMED, "--set", "s3.bucket=bkt"), "NetworkPolicy"))

    def test_network_policy_admits_every_client_and_only_peers_on_the_cluster_port(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.networkPolicy.enabled=true")
        policy = documents(rendered, "NetworkPolicy")["test-ursula"]

        self.assertIn(
            "  podSelector:\n    matchLabels:\n      app.kubernetes.io/name: ursula\n"
            "      app.kubernetes.io/instance: test\n  policyTypes:\n    - Ingress\n",
            policy,
        )
        # The client rule names no source, so it admits every one.
        self.assertIn(
            "    - ports:\n        - protocol: TCP\n          port: 4437\n"
            "    # Cluster plane: only this release's server pods.\n",
            policy,
        )
        self.assertIn(
            "    - ports:\n        - protocol: TCP\n          port: 4439\n      from:\n"
            "        - podSelector:\n            matchLabels:\n"
            "              app.kubernetes.io/name: ursula\n              app.kubernetes.io/instance: test\n",
            policy,
        )
        self.assertNotIn("4438", policy)

    def test_network_policy_limits_client_ingress_to_the_configured_sources(self) -> None:
        rendered = render_chart(
            *NAMED, "--set", "s3.bucket=bkt", "--set", "server.networkPolicy.enabled=true",
            "--set", "server.networkPolicy.clientIngressFrom[0].namespaceSelector.matchLabels.team=streams",
        )
        policy = documents(rendered, "NetworkPolicy")["test-ursula"]

        self.assertIn(
            "          port: 4437\n      from:\n"
            "        - namespaceSelector:\n            matchLabels:\n              team: streams\n"
            "        - podSelector:\n            matchLabels:\n"
            "              app.kubernetes.io/name: ursula-gateway\n              app.kubernetes.io/instance: test\n"
            "        - podSelector:\n            matchLabels:\n"
            "              app.kubernetes.io/name: ursula-test\n              app.kubernetes.io/instance: test\n"
            "              app.kubernetes.io/component: helm-test\n",
            policy,
        )
        self.assertIn(
            "              app.kubernetes.io/component: helm-test\n"
            "        - podSelector:\n            matchLabels:\n"
            "              app.kubernetes.io/name: ursula-scale-check\n              app.kubernetes.io/instance: test\n"
            "              app.kubernetes.io/component: scale-check\n",
            policy,
        )
        # The test pod's own labels match that selector, and not the
        # server Services' selector.
        test_pod = documents(rendered, "Pod")["test-ursula-wait-ready"]
        self.assertIn(
            "    app.kubernetes.io/name: ursula-test\n    app.kubernetes.io/instance: test\n"
            "    app.kubernetes.io/component: helm-test\n",
            test_pod,
        )

        bare = documents(render_chart(
            *NAMED, "--set", "s3.bucket=bkt", "--set", "server.networkPolicy.enabled=true",
            "--set", "server.networkPolicy.clientIngressFrom[0].podSelector.matchLabels.role=client",
            "--set", "gateway.enabled=false", "--set", "tests.enabled=false",
        ), "NetworkPolicy")["test-ursula"]
        self.assertNotIn("ursula-gateway", bare)
        self.assertNotIn("helm-test", bare)
        self.assertIn("scale-check", bare)

    def test_network_policy_refuses_an_admin_plane_off_loopback(self) -> None:
        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
             "--set", "server.networkPolicy.enabled=true", "--set", "server.adminListen=0.0.0.0:4438"],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("server.adminListen (0.0.0.0:4438) is not on loopback", result.stderr)
        # Off loopback without the policy, or on loopback with it, renders.
        render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.adminListen=0.0.0.0:4438")
        render_chart(*NAMED, "--set", "s3.bucket=bkt", "--set", "server.networkPolicy.enabled=true",
                     "--set", "server.adminListen=localhost:4438")

    def test_client_port_must_differ_from_the_admin_port(self) -> None:
        result = subprocess.run(
            ["helm", "template", "test", "charts/ursula", *NAMED, "--set", "s3.bucket=bkt",
             "--set", "server.adminListen=127.0.0.1:4437"],
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("server.ports.client must differ from the server.adminListen port", result.stderr)

    def test_network_policy_with_a_shared_port_admits_peers_on_the_client_port(self) -> None:
        rendered = render_chart(
            *NAMED, "--set", "s3.bucket=bkt", "--set", "server.networkPolicy.enabled=true",
            "--set", "server.clusterListen=false",
        )
        policy = documents(rendered, "NetworkPolicy")["test-ursula"]

        self.assertNotIn("4439", policy)
        self.assertIn(
            "    - ports:\n        - protocol: TCP\n          port: 4437\n      from:\n"
            "        - podSelector:\n",
            policy,
        )

    def test_cluster_id_is_required_for_every_replica_count(self) -> None:
        # The chart renders [[raft.peers]] for every replica count, and a
        # node with peers refuses to start without server.cluster_id.
        for replicas in ("1", "3"):
            with self.subTest(replicas=replicas):
                unnamed = subprocess.run(
                    ["helm", "template", "rel", "charts/ursula", "--set", "s3.bucket=bkt",
                     "--set", f"server.replicaCount={replicas}"],
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(unnamed.returncode, 0)
                self.assertIn("server.clusterId is required", unnamed.stderr)
                config = tomllib.loads(render_config(
                    *NAMED, "--set", "s3.bucket=bkt", "--set", f"server.replicaCount={replicas}"))
                self.assertEqual(len(config["raft"]["peers"]), int(replicas))
                self.assertEqual(config["server"]["cluster_id"], "test")

    def test_cluster_id_can_be_set_and_is_validated(self) -> None:
        config = render_config("--set", "s3.bucket=bkt", "--set", "server.clusterId=prod-eu-1")
        self.assertEqual(tomllib.loads(config)["server"]["cluster_id"], "prod-eu-1")
        for invalid in ("a/b", "x" * 65):
            with self.assertRaises(subprocess.CalledProcessError):
                render_chart("--set", "s3.bucket=bkt", "--set", f"server.clusterId={invalid}")

    def test_max_uncommitted_value_uses_single_raft_table(self) -> None:
        config = render_config(*NAMED, "--set", "raft.maxUncommittedBytesPerGroup=8388608", "--set", "s3.bucket=bkt")

        raft_table_count = sum(line.strip() == "[raft]" for line in config.splitlines())
        self.assertEqual(raft_table_count, 1)
        parsed = tomllib.loads(config)
        self.assertEqual(parsed["raft"]["max_uncommitted_size_per_group"], "8388608")

    def test_max_uncommitted_zero_is_rendered(self) -> None:
        config = render_config(*NAMED, "--set", "raft.maxUncommittedBytesPerGroup=0", "--set", "s3.bucket=bkt")
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["raft"]["max_uncommitted_size_per_group"], "0")

    def test_wal_disk_watermarks_and_http_readiness_are_rendered(self) -> None:
        rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt")
        config = render_config(*NAMED, "--set", "s3.bucket=bkt")
        wal = tomllib.loads(config)["raft"]["wal"]

        self.assertEqual(wal["min_available_size"], "536870912")
        self.assertEqual(wal["resume_available_size"], "1073741824")
        self.assertEqual(wal["segment_size"], "67108864")
        self.assertEqual(wal["cache_size"], "268435456")
        self.assertIn(
            "readinessProbe:\n            httpGet:\n              path: /__ursula/ready\n              port: client",
            rendered,
        )

    def test_wal_segment_and_cache_sizes_are_rendered_and_validated(self) -> None:
        wal = tomllib.loads(
            render_config(*NAMED, 
                "--set",
                "s3.bucket=bkt",
                "--set",
                "raft.walSegmentBytes=8388608",
                "--set",
                "raft.walCacheBytes=33554432",
            )
        )["raft"]["wal"]
        self.assertEqual(wal["segment_size"], "8388608")
        self.assertEqual(wal["cache_size"], "33554432")

        result = subprocess.run(
            [
                "helm",
                "template",
                "test",
                "charts/ursula",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "raft.walSegmentBytes=1024",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("walSegmentBytes", result.stderr)

    def test_wal_fsync_policy_is_rendered_and_validated(self) -> None:
        # Unset by default: the server resolves it from the replication factor.
        wal = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))["raft"]["wal"]
        self.assertNotIn("fsync", wal)

        wal = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt", "--set", "raft.walFsync=always"))[
            "raft"
        ]["wal"]
        self.assertEqual(wal["fsync"], "always")

        result = subprocess.run(
            [
                "helm",
                "template",
                "test",
                "charts/ursula",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "raft.walFsync=interval",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("walFsync", result.stderr)

    def test_every_server_pod_keeps_its_wal_on_the_raft_data_pvc(self) -> None:
        cases = {
            "one voter": ("--set", "server.replicaCount=1"),
            "three voters": ("--set", "server.replicaCount=3"),
            "five voters": ("--set", "server.replicaCount=5"),
        }
        for name, values in cases.items():
            with self.subTest(name=name):
                rendered = render_chart(*NAMED, "--set", "s3.bucket=bkt", *values)
                statefulset = re.search(
                    r"kind: StatefulSet\n.*?(?=\n---|\Z)", rendered, re.S
                ).group(0)
                self.assertIn(
                    "- name: raft-data\n              mountPath: /var/lib/ursula/raft",
                    statefulset,
                )
                self.assertIn(
                    "  volumeClaimTemplates:\n    - metadata:\n        name: raft-data\n",
                    statefulset,
                )
                self.assertIn('storage: "20Gi"', statefulset)
                self.assertNotIn("- name: raft-data\n          emptyDir", statefulset)
                wal = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt", *values))["raft"]["wal"]
                self.assertEqual(wal["path"], "/var/lib/ursula/raft")
                self.assertNotIn("backend", wal)
                self.assertNotIn("allow_volatile_multi_peer", wal)

    def test_removed_storage_values_are_refused(self) -> None:
        for removed in (
            "raft.storageMode=memory",
            "raft.allowVolatileMultiPeer=true",
            "persistence.enabled=false",
            "raft.logDir=",
        ):
            with self.subTest(removed=removed):
                result = subprocess.run(
                    [
                        "helm",
                        "template",
                        "test",
                        "charts/ursula",
                        "--set",
                        "s3.bucket=bkt",
                        "--set",
                        removed,
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(removed.split("=", 1)[0].rsplit(".", 1)[1], result.stderr)

    def test_removed_indexer_values_are_refused(self) -> None:
        for removed in (
            "indexer.enabled=false",
            "deploymentContract.indexerRoleArn=arn:aws:iam::123456789012:role/indexer",
        ):
            with self.subTest(removed=removed):
                result = subprocess.run(
                    [
                        "helm",
                        "template",
                        "test",
                        "charts/ursula",
                        "--set",
                        "s3.bucket=bkt",
                        "--set",
                        removed,
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("indexer", result.stderr)

    def test_cold_max_hot_bytes_zero_is_rendered(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "coldStorage.enabled=true",
            "--set",
            "coldStorage.flush.maxHotBytesPerGroup=0",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["storage"]["cold"]["max_hot_size_per_group"], "0")

    def test_cold_pressure_hot_bytes_are_rendered(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "coldStorage.enabled=true",
            "--set",
            "coldStorage.flush.pressureHotBytes=33554432",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["storage"]["cold"]["flush_pressure_hot_size"], "33554432")

    def test_snapshot_pressure_limits_are_rendered(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "raft.snapshotPressureMaxGroupsPerTick=8",
            "--set",
            "raft.snapshotBuildMaxConcurrency=1",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["raft"]["snapshot_pressure_max_groups_per_tick"], 8)
        self.assertEqual(parsed["raft"]["snapshot_build_max_concurrency"], 1)

    def test_snapshot_build_concurrency_defaults_to_the_server_default(self) -> None:
        # Unset, the key is not rendered, so each server keeps its own
        # default: a pod that still runs an older image too.
        parsed = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))

        self.assertNotIn("snapshot_build_max_concurrency", parsed["raft"])

    def test_deleted_data_max_age_renders_only_when_set(self) -> None:
        # Unset, the key is not rendered, so a pod that still runs an older
        # image never gets a key it does not know.
        parsed = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))
        self.assertNotIn("deleted_data_max_age", parsed["raft"])

        config = render_config(
            *NAMED,
            "--set",
            "raft.deletedDataMaxAgeMs=7200000",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)
        self.assertEqual(parsed["raft"]["deleted_data_max_age"], "7200000ms")

    def test_deleted_data_max_age_below_one_is_refused(self) -> None:
        result = subprocess.run(
            [
                "helm",
                "template",
                "test",
                "charts/ursula",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "raft.deletedDataMaxAgeMs=0",
            ],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("deletedDataMaxAgeMs", result.stderr)

    def test_snapshot_build_concurrency_below_one_is_refused(self) -> None:
        result = subprocess.run(
            [
                "helm",
                "template",
                "test",
                "charts/ursula",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "raft.snapshotBuildMaxConcurrency=0",
            ],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("snapshotBuildMaxConcurrency", result.stderr)

    def test_snapshot_s3_renders_complete_config(self) -> None:
        config = render_config(*NAMED, "--set", "snapshotStore.backend=s3", "--set", "s3.bucket=bkt")
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["storage"]["snapshot"]["backend"], "s3")
        self.assertEqual(parsed["storage"]["cold"]["s3"]["bucket"], "bkt")

    def test_snapshot_drive_interval_is_rendered(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "snapshotStore.driveIntervalMs=10000",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["storage"]["snapshot"]["drive_interval"], "10000ms")

    def test_snapshot_backstop_logs_renders_only_when_set(self) -> None:
        parsed = tomllib.loads(render_config(*NAMED, "--set", "s3.bucket=bkt"))
        self.assertNotIn("snapshot_backstop_logs", parsed["raft"])
        parsed = tomllib.loads(
            render_config(*NAMED, "--set", "s3.bucket=bkt", "--set", "raft.snapshotBackstopLogs=5000")
        )
        self.assertEqual(parsed["raft"]["snapshot_backstop_logs"], 5000)

    def test_snapshot_drive_interval_zero_is_refused(self) -> None:
        result = subprocess.run(
            [
                "helm",
                "template",
                "test",
                "charts/ursula",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "snapshotStore.driveIntervalMs=0",
            ],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("driveIntervalMs", result.stderr)

    def test_snapshot_store_request_budget_renders_only_when_set(self) -> None:
        parsed = tomllib.loads(
            render_config(*NAMED, "--set", "snapshotStore.backend=s3", "--set", "s3.bucket=bkt")
        )
        self.assertNotIn("s3_timeout", parsed["storage"]["snapshot"])
        self.assertNotIn("s3_max_retries", parsed["storage"]["snapshot"])

        parsed = tomllib.loads(
            render_config(
                *NAMED,
                "--set",
                "snapshotStore.backend=s3",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "snapshotStore.s3TimeoutMs=5000",
                "--set",
                "snapshotStore.s3MaxRetries=0",
            )
        )
        self.assertEqual(parsed["storage"]["snapshot"]["s3_timeout"], "5000ms")
        self.assertEqual(parsed["storage"]["snapshot"]["s3_max_retries"], 0)

    def test_cold_cache_zero_can_disable_default_cache(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "coldStorage.enabled=true",
            "--set",
            "coldStorage.cache.maxSizeBytes=0",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertEqual(parsed["storage"]["cold"]["cache"]["max_size"], "0")

    def test_cold_cache_null_renders_no_cache_section(self) -> None:
        config = render_config(*NAMED, 
            "--set",
            "coldStorage.enabled=true",
            "--set",
            "coldStorage.cache=null",
            "--set",
            "s3.bucket=bkt",
        )
        parsed = tomllib.loads(config)

        self.assertNotIn("cache", parsed["storage"]["cold"])

    def test_defaults_enable_compaction_and_follow_the_runtime_snapshot_default(self) -> None:
        parsed = tomllib.loads(render_config(*NAMED, "--set", "coldStorage.enabled=true", "--set", "s3.bucket=bkt"))

        self.assertIs(parsed["storage"]["cold"]["compaction_enabled"], True)
        # "auto" is Ursula's own default: S3 snapshots with an S3 cold store,
        # inline otherwise. The chart no longer pins "inline".
        self.assertEqual(parsed["storage"]["snapshot"]["backend"], "auto")
        self.assertEqual(parsed["storage"]["snapshot"]["s3_prefix"], "snapshots")

    def test_default_snapshot_backend_without_cold_storage_needs_no_bucket(self) -> None:
        parsed = tomllib.loads(render_config(*NAMED, ))

        self.assertEqual(parsed["storage"]["cold"]["backend"], "none")
        self.assertEqual(parsed["storage"]["snapshot"]["backend"], "auto")
        self.assertNotIn("s3", parsed["storage"]["cold"])

    def test_explicit_inline_snapshots_and_disabled_compaction_still_render(self) -> None:
        parsed = tomllib.loads(
            render_config(*NAMED, 
                "--set",
                "coldStorage.enabled=true",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "coldStorage.compaction.enabled=false",
                "--set",
                "snapshotStore.backend=inline",
            )
        )

        self.assertIs(parsed["storage"]["cold"]["compaction_enabled"], False)
        self.assertEqual(parsed["storage"]["snapshot"]["backend"], "inline")
        self.assertNotIn("s3_prefix", parsed["storage"]["snapshot"])

    def test_compaction_defaults_on_when_values_omit_the_key(self) -> None:
        parsed = tomllib.loads(
            render_config(*NAMED, 
                "--set",
                "coldStorage.enabled=true",
                "--set",
                "s3.bucket=bkt",
                "--set",
                "coldStorage.compaction=null",
            )
        )

        self.assertIs(parsed["storage"]["cold"]["compaction_enabled"], True)


    def test_cold_health_renders_only_when_set(self) -> None:
        cold = (*NAMED, "--set", "coldStorage.enabled=true", "--set", "s3.bucket=bkt")
        self.assertNotIn("governance", tomllib.loads(render_config(*cold)))

        parsed = tomllib.loads(
            render_config(
                *cold,
                "--set",
                "coldStorage.flush.maxHotBytesPerGroup=33554432",
                "--set",
                "governance.coldHealth.hotSizeHigh=25165824",
                "--set",
                "governance.coldHealth.hotSizeLow=16777216",
                "--set",
                "governance.coldHealth.intervalMs=1000",
                "--set",
                "governance.coldHealth.unhealthyTicks=4",
                "--set",
                "governance.coldHealth.healTicks=6",
            )
        )
        self.assertEqual(parsed["storage"]["cold"]["max_hot_size_per_group"], "33554432")
        self.assertEqual(
            parsed["governance"]["cold_health"],
            {
                "interval": "1000ms",
                "unhealthy_ticks": 4,
                "heal_ticks": 6,
                "hot_size_high": "25165824",
                "hot_size_low": "16777216",
            },
        )

    def test_cold_health_watermarks_follow_the_servers_rule(self) -> None:
        cold = ("--set", "coldStorage.enabled=true", "--set", "s3.bucket=bkt")
        cases = {
            # The server default high watermark (48 MiB) is not below a 32 MiB ceiling.
            "hotSizeHigh": ("--set", "coldStorage.flush.maxHotBytesPerGroup=33554432"),
            # A 24 MiB high under the server default low watermark (32 MiB).
            "hotSizeLow": ("--set", "governance.coldHealth.hotSizeHigh=25165824"),
            # A high watermark at the flush threshold.
            "minHotBytes": (
                "--set",
                "governance.coldHealth.hotSizeHigh=8388608",
                "--set",
                "governance.coldHealth.hotSizeLow=4194304",
            ),
        }
        for named, values in cases.items():
            with self.subTest(named):
                result = subprocess.run(
                    ["helm", "template", "test", "charts/ursula", *NAMED, *cold, *values],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("governance.coldHealth", result.stderr)
                self.assertIn(named, result.stderr)

    def test_cluster_probe_renders_only_when_set(self) -> None:
        named = (*NAMED, "--set", "s3.bucket=bkt")
        self.assertNotIn("governance", tomllib.loads(render_config(*named)))

        # One value renders alone, so the server keeps its default for the others.
        interval = tomllib.loads(
            render_config(*named, "--set", "governance.clusterProbe.intervalMs=1500")
        )
        self.assertEqual(interval["governance"], {"cluster_probe": {"interval": "1500ms"}})

        every = tomllib.loads(
            render_config(
                *named,
                "--set",
                "governance.clusterProbe.intervalMs=1000",
                "--set",
                "governance.clusterProbe.probeSizeBytes=32768",
                "--set",
                "governance.clusterProbe.timeoutMs=300",
                "--set",
                "governance.clusterProbe.unhealthyTicks=3",
                "--set",
                "governance.clusterProbe.healTicks=8",
            )
        )
        self.assertEqual(
            every["governance"],
            {
                "cluster_probe": {
                    "interval": "1000ms",
                    "probe_size": "32768",
                    "timeout": "300ms",
                    "unhealthy_ticks": 3,
                    "heal_ticks": 8,
                }
            },
        )


if __name__ == "__main__":
    unittest.main()
