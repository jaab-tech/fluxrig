# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
"""Keywords for the operator actions suite: the Mixer API calls an operator
makes on a running deployment.

Each call asserts its status here rather than in the suite, so a failure names
the method, the URL and the body the Mixer answered with: that is where it says
why it refused.
"""

import json

import requests
from robot.api import logger
from robot.api.deco import keyword, library


@library(scope="GLOBAL")
class OperatorLibrary:
    ROBOT_LIBRARY_VERSION = "1.0"

    @keyword
    def api_call(self, method, url, body=None, expect_status=200):
        """Sends one request and returns the decoded JSON answer, or its text
        when the answer is not JSON."""
        data = None if body is None else (body if isinstance(body, str) else json.dumps(body))
        headers = {"Content-Type": "application/json"} if data is not None else {}
        resp = requests.request(method, url, data=data, headers=headers, timeout=60)
        logger.info("%s %s -> %d %s" % (method, url, resp.status_code, resp.text[:300]))
        if int(expect_status) != resp.status_code:
            raise AssertionError(
                "%s %s answered %d, expected %s:\n%s"
                % (method, url, resp.status_code, expect_status, resp.text[:600]))
        try:
            return resp.json()
        except ValueError:
            return resp.text

    @keyword
    def rack_id_by_name(self, api, name):
        """The machine ID of the Rack of that name. The Rack actions take it."""
        for rack in self.api_call("GET", api + "/racks"):
            if rack.get("name") == name:
                return rack["machine_id"]
        raise AssertionError("no Rack named %s in %s/racks" % (name, api))

    @keyword
    def upload_scenario(self, api, path):
        """Files a scenario in the content store under the name and version it
        declares, without activating it. Returns the answer of the Mixer."""
        with open(path, "rb") as f:
            data = f.read()
        resp = requests.post(api + "/scenarios", data=data,
                             headers={"Content-Type": "application/yaml"}, timeout=60)
        logger.info("POST %s/scenarios -> %d %s" % (api, resp.status_code, resp.text[:300]))
        if resp.status_code not in (200, 201):
            raise AssertionError("the upload of %s answered %d:\n%s" % (path, resp.status_code, resp.text[:600]))
        return resp.json()

    @keyword
    def gear_state(self, api, rack, gear):
        """The state of one gear, as the Rack reports it: a dictionary with
        state, by, reason and restarts."""
        answer = self.api_call("GET", "%s/racks/%s/gears" % (api, rack))
        for g in answer.get("gears", []):
            if g.get("gear") == gear:
                return g
        raise AssertionError("%s reports no gear %s: %s" % (rack, gear, answer))

    @keyword
    def open_tap_of(self, api, rack, gear, port):
        """The open tap of one port in the list of the Rack, or None."""
        answer = self.api_call("GET", "%s/racks/%s/taps" % (api, rack))
        for t in answer.get("taps") or []:
            if t.get("gear") == gear and t.get("port") == port:
                return t
        return None

    @keyword
    def version_of(self, items, tag):
        """The entry of one version in a listing."""
        for item in items:
            if item.get("tag") == tag:
                return item
        raise AssertionError("the listing has no version %s: %s" % (tag, [i.get("tag") for i in items]))

    @keyword
    def flux_ids_received(self, path):
        """The FluxIDs the receiver wrote, one JSON object per line."""
        ids = []
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    ids.append(json.loads(line).get("flux_id"))
        return ids
