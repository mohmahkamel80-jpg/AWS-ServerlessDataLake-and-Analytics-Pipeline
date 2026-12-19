"""Static checks on template.yaml: the pieces must agree with each other and with the files in the repo.

No AWS account is needed. These catch the mistakes that otherwise only show up as a failed deployment or
a Glue job that cannot find its table.
"""
import os
import re
import unittest

import yaml

ROOT = os.path.join(os.path.dirname(__file__), "..")
PSEUDO = {"AWS::AccountId", "AWS::Region", "AWS::Partition", "AWS::StackName", "AWS::URLSuffix", "AWS::NoValue"}


class CfnLoader(yaml.SafeLoader):
    pass


def _tag(loader, suffix, node):
    name = suffix if suffix == "Ref" else f"Fn::{suffix}"
    if isinstance(node, yaml.ScalarNode):
        return {name: loader.construct_scalar(node)}
    if isinstance(node, yaml.SequenceNode):
        return {name: loader.construct_sequence(node, deep=True)}
    return {name: loader.construct_mapping(node, deep=True)}


CfnLoader.add_multi_constructor("!", _tag)

with open(os.path.join(ROOT, "template.yaml"), encoding="utf-8") as handle:
    TEMPLATE = yaml.load(handle, CfnLoader)
RES = TEMPLATE["Resources"]


def of_type(kind):
    return {name: r for name, r in RES.items() if r["Type"] == kind}


def walk(node):
    """Yield every value in a nested structure."""
    yield node
    if isinstance(node, dict):
        for value in node.values():
            yield from walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from walk(value)


def flat(value):
    """Turn Fn::Sub / literal values into a plain string for substring checks."""
    if isinstance(value, dict) and "Fn::Sub" in value:
        return value["Fn::Sub"]
    return value if isinstance(value, str) else ""


class ReferenceTests(unittest.TestCase):
    def test_all_references_resolve(self):
        known = set(RES) | set(TEMPLATE["Parameters"]) | PSEUDO
        missing = set()
        for node in walk(TEMPLATE["Resources"]):
            if not isinstance(node, dict):
                continue
            if "Ref" in node and node["Ref"] not in known:
                missing.add(node["Ref"])
            if "Fn::GetAtt" in node:
                target = node["Fn::GetAtt"]
                target = target[0] if isinstance(target, list) else target.split(".")[0]
                if target not in known:
                    missing.add(target)
            if "Fn::Sub" in node:
                text = node["Fn::Sub"] if isinstance(node["Fn::Sub"], str) else node["Fn::Sub"][0]
                for name in re.findall(r"\$\{([^}!]+)\}", text):
                    if name.split(".")[0] not in known:
                        missing.add(name)
        self.assertEqual(missing, set())

    def test_outputs_resolve(self):
        for name, output in TEMPLATE["Outputs"].items():
            value = output["Value"]
            target = value.get("Ref") or value["Fn::GetAtt"][0]
            self.assertIn(target, set(RES) | set(TEMPLATE["Parameters"]), name)

    def test_conditions_exist(self):
        for name, resource in RES.items():
            if "Condition" in resource:
                self.assertIn(resource["Condition"], TEMPLATE["Conditions"], name)

    def test_quicksight_resources_are_all_optional(self):
        for name, resource in RES.items():
            if resource["Type"].startswith("AWS::QuickSight::"):
                self.assertEqual(resource.get("Condition"), "HasQuickSight", name)


class StorageTests(unittest.TestCase):
    def test_buckets_are_private_and_encrypted(self):
        buckets = of_type("AWS::S3::Bucket")
        self.assertEqual(len(buckets), 2)
        for name, bucket in buckets.items():
            props = bucket["Properties"]
            self.assertTrue(all(props["PublicAccessBlockConfiguration"].values()), name)
            self.assertIn("BucketEncryption", props, name)

    def test_buckets_require_tls(self):
        policies = of_type("AWS::S3::BucketPolicy")
        self.assertEqual(len(policies), 2)
        for policy in policies.values():
            statement = policy["Properties"]["PolicyDocument"]["Statement"][0]
            self.assertEqual(statement["Effect"], "Deny")
            self.assertEqual(statement["Condition"]["Bool"]["aws:SecureTransport"], "false")

    def lifecycle(self):
        rules = RES["LakeBucket"]["Properties"]["LifecycleConfiguration"]["Rules"]
        return {rule["Prefix"]: rule for rule in rules if "Prefix" in rule}

    def test_raw_and_curated_use_intelligent_tiering(self):
        rules = self.lifecycle()
        for prefix in ("raw/", "curated/"):
            classes = [t["StorageClass"] for t in rules[prefix]["Transitions"]]
            self.assertEqual(classes[0], "INTELLIGENT_TIERING", prefix)

    def test_aggregated_zone_has_no_lifecycle_transition(self):
        self.assertNotIn("aggregated/", self.lifecycle())

    def test_temporary_prefixes_expire(self):
        rules = self.lifecycle()
        for prefix in ("errors/", "quarantine/", "tmp/"):
            self.assertIn("ExpirationInDays", rules[prefix], prefix)

    def test_raw_retention_cannot_be_shorter_than_the_transitions(self):
        last_transition = max(t["TransitionInDays"] for t in self.lifecycle()["raw/"]["Transitions"])
        self.assertGreater(TEMPLATE["Parameters"]["RawRetentionDays"]["MinValue"], last_transition)

    def test_multipart_cleanup_on_both_buckets(self):
        for name in ("LakeBucket", "AthenaResultsBucket"):
            rules = RES[name]["Properties"]["LifecycleConfiguration"]["Rules"]
            self.assertTrue(any("AbortIncompleteMultipartUpload" in r for r in rules), name)


class FirehoseTests(unittest.TestCase):
    cfg = RES["OrdersDeliveryStream"]["Properties"]["ExtendedS3DestinationConfiguration"]

    def test_gzip_and_buffering(self):
        self.assertEqual(self.cfg["CompressionFormat"], "GZIP")
        self.assertEqual(self.cfg["BufferingHints"]["IntervalInSeconds"], {"Ref": "FirehoseBufferSeconds"})
        self.assertEqual(self.cfg["BufferingHints"]["SizeInMBs"], {"Ref": "FirehoseBufferMB"})

    def test_hive_style_partition_prefix_in_the_raw_zone(self):
        self.assertTrue(self.cfg["Prefix"].startswith("raw/orders/ingest_date="))
        self.assertIn("!{timestamp:yyyy-MM-dd}", self.cfg["Prefix"])

    def test_errors_go_to_a_separate_prefix(self):
        self.assertTrue(self.cfg["ErrorOutputPrefix"].startswith("errors/"))

    def test_firehose_role_cannot_write_outside_raw_and_errors(self):
        statements = RES["FirehoseRole"]["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
        writes = [s for s in statements if "s3:PutObject" in s["Action"]][0]
        resources = [flat(r) for r in writes["Resource"]]
        self.assertTrue(all("/raw/" in r or "/errors/" in r for r in resources), resources)


class GlueTests(unittest.TestCase):
    def table_names(self):
        """Table name = crawler TablePrefix + last folder of each S3 target."""
        names = set()
        for crawler in of_type("AWS::Glue::Crawler").values():
            props = crawler["Properties"]
            for target in props["Targets"]["S3Targets"]:
                folder = flat(target["Path"]).rstrip("/").split("/")[-1]
                names.add(props["TablePrefix"] + folder)
        return names

    def test_expected_tables(self):
        self.assertEqual(self.table_names(), {"raw_orders", "curated_orders", "agg_daily_sales", "agg_product_daily"})

    def test_crawler_prefixes_are_distinct(self):
        prefixes = [c["Properties"]["TablePrefix"] for c in of_type("AWS::Glue::Crawler").values()]
        self.assertEqual(len(prefixes), len(set(prefixes)))

    def test_crawlers_point_at_the_right_zones(self):
        zones = {
            "RawCrawler": "/raw/orders/",
            "CuratedCrawler": "/curated/orders/",
        }
        for name, folder in zones.items():
            path = flat(RES[name]["Properties"]["Targets"]["S3Targets"][0]["Path"])
            self.assertIn(folder, path)
        for target in RES["AggregatedCrawler"]["Properties"]["Targets"]["S3Targets"]:
            self.assertIn("/aggregated/", flat(target["Path"]))

    def test_jobs_read_tables_that_crawlers_create(self):
        tables = self.table_names()
        raw_job = RES["RawToCuratedJob"]["Properties"]["DefaultArguments"]
        agg_job = RES["CuratedToAggregatedJob"]["Properties"]["DefaultArguments"]
        self.assertIn(raw_job["--RAW_TABLE"], tables)
        self.assertIn(agg_job["--CURATED_TABLE"], tables)

    def test_jobs_write_where_crawlers_look(self):
        raw_job = RES["RawToCuratedJob"]["Properties"]["DefaultArguments"]
        agg_job = RES["CuratedToAggregatedJob"]["Properties"]["DefaultArguments"]
        self.assertEqual(flat(raw_job["--CURATED_PATH"]), flat(RES["CuratedCrawler"]["Properties"]["Targets"]["S3Targets"][0]["Path"]))
        base = flat(agg_job["--AGGREGATED_PATH"]).rstrip("/")
        for target in RES["AggregatedCrawler"]["Properties"]["Targets"]["S3Targets"]:
            self.assertTrue(flat(target["Path"]).startswith(base + "/"))

    def test_job_scripts_exist_in_the_repo(self):
        for name in ("RawToCuratedJob", "CuratedToAggregatedJob"):
            props = RES[name]["Properties"]
            script = flat(props["Command"]["ScriptLocation"]).rsplit("/", 1)[1]
            self.assertTrue(os.path.isfile(os.path.join(ROOT, "glue", script)), script)
            helper = flat(props["DefaultArguments"]["--extra-py-files"]).rsplit("/", 1)[1]
            self.assertTrue(os.path.isfile(os.path.join(ROOT, "glue", helper)), helper)

    def test_scripts_are_uploaded_to_a_prefix_the_role_can_read(self):
        statements = RES["GlueRole"]["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
        readable = [flat(r) for s in statements if s["Action"] == "s3:GetObject" for r in s["Resource"]]
        self.assertTrue(any("/scripts/" in r for r in readable))

    def test_glue_role_cannot_write_to_the_raw_zone(self):
        statements = RES["GlueRole"]["Properties"]["Policies"][0]["PolicyDocument"]["Statement"]
        for statement in statements:
            if "s3:PutObject" in statement["Action"]:
                for resource in statement["Resource"]:
                    self.assertNotIn("/raw/", flat(resource))

    def test_bookmarks_on_ingest_job_only(self):
        self.assertEqual(RES["RawToCuratedJob"]["Properties"]["DefaultArguments"]["--job-bookmark-option"], "job-bookmark-enable")
        self.assertEqual(RES["CuratedToAggregatedJob"]["Properties"]["DefaultArguments"]["--job-bookmark-option"], "job-bookmark-disable")

    def test_workflow_chain_is_in_order(self):
        """Each conditional trigger must wait for the previous step and start the next one."""
        expected = [
            ("RawCrawledTrigger", "RawCrawler", "RawToCuratedJob"),
            ("CuratedJobDoneTrigger", "RawToCuratedJob", "CuratedCrawler"),
            ("CuratedCrawledTrigger", "CuratedCrawler", "CuratedToAggregatedJob"),
            ("AggregationDoneTrigger", "CuratedToAggregatedJob", "AggregatedCrawler"),
        ]
        for trigger, waits_for, starts in expected:
            props = RES[trigger]["Properties"]
            condition = props["Predicate"]["Conditions"][0]
            self.assertIn({"Ref": waits_for}, condition.values(), trigger)
            self.assertIn({"Ref": starts}, props["Actions"][0].values(), trigger)
            self.assertEqual(props["Type"], "CONDITIONAL")
            self.assertEqual(props["WorkflowName"], {"Ref": "PipelineWorkflow"})
        self.assertIn({"Ref": "RawCrawler"}, RES["StartTrigger"]["Properties"]["Actions"][0].values())


class AthenaTests(unittest.TestCase):
    def test_workgroup_guard_rails(self):
        config = RES["AthenaWorkGroup"]["Properties"]["WorkGroupConfiguration"]
        self.assertTrue(config["EnforceWorkGroupConfiguration"])
        self.assertGreater(config["BytesScannedCutoffPerQuery"], 0)
        self.assertEqual(config["EngineVersion"]["SelectedEngineVersion"], "Athena engine version 3")

    def test_sql_only_uses_tables_that_exist(self):
        tables = {"raw_orders", "curated_orders", "agg_daily_sales", "agg_product_daily"}
        statements = [r["Properties"]["QueryString"] for r in of_type("AWS::Athena::NamedQuery").values()]
        folder = os.path.join(ROOT, "athena", "queries")
        statements += [open(os.path.join(folder, f), encoding="utf-8").read() for f in sorted(os.listdir(folder))]
        for sql in statements:
            used = set(re.findall(r"\b(?:FROM|JOIN)\s+\"?(?:\w+\"?\.\"?)?(\w+)", sql, re.IGNORECASE))
            self.assertTrue(used, sql)
            self.assertTrue(used <= tables, (used - tables, sql))

    def test_sql_files_end_with_semicolon(self):
        folder = os.path.join(ROOT, "athena", "queries")
        for name in os.listdir(folder):
            text = open(os.path.join(folder, name), encoding="utf-8").read().strip()
            self.assertTrue(text.endswith(";"), name)

    def test_quicksight_sql_columns_exist_in_the_aggregation_code(self):
        """Every column QuickSight selects must be produced by glue/transforms.py."""
        code = open(os.path.join(ROOT, "glue", "transforms.py"), encoding="utf-8").read()
        for name, table in (("DailySalesDataSet", "daily_sales"), ("ProductDailyDataSet", "product_daily")):
            table_map = RES[name]["Properties"]["PhysicalTableMap"]
            custom = next(iter(table_map.values()))["CustomSql"]
            for column in custom["Columns"]:
                self.assertIn(f'"{column["Name"]}"', code, f"{name}.{column['Name']}")


if __name__ == "__main__":
    unittest.main()
