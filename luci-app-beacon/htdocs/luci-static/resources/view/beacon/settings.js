"use strict";
"require view";
"require form";
"require uci";
"require rpc";
"require ui";

var BEACON_VERSION = null; // 实际版本从 /api/status 读取，不写死

function fmtUptime(sec) {
	sec = Math.max(0, Math.floor(sec || 0));
	var d = Math.floor(sec / 86400), h = Math.floor(sec % 86400 / 3600), m = Math.floor(sec % 3600 / 60);
	if (d) return d + "d " + h + "h";
	if (h) return h + "h " + m + "m";
	return m + "m";
}
function newerVersion(tag, cur) {
	var a = String(tag || "").replace(/^v/, "").split(".").map(Number);
	var b = String(cur).split(".").map(Number);
	for (var i = 0; i < 3; i++) { if ((a[i]||0) !== (b[i]||0)) return (a[i]||0) > (b[i]||0); }
	return false;
}

var callServiceList = rpc.declare({
	object: "service",
	method: "list",
	params: [ "name" ],
	expect: { "": {} }
});

return view.extend({
	load: function() {
		return Promise.all([
			uci.load("beacon"),
			callServiceList("beacon").catch(function() { return {}; })
		]);
	},

	render: function(data) {
		var svc = data[1] || {};
		var running = false;
		try {
			var inst = svc.beacon.instances;
			for (var k in inst) { if (inst[k].running) running = true; }
		} catch (e) {}

		var m, s, o;
		m = new form.Map("beacon", _("Beacon"),
			_("Self-hosted mihomo traffic history statistics. Controller settings are in the Beacon panel itself."));

		s = m.section(form.NamedSection, "main", "beacon", _("Settings"));
		s.anonymous = true;

		o = s.option(form.Flag, "enabled", _("Enable"));
		o.rmempty = false;

		o = s.option(form.Value, "port", _("Port"));
		o.datatype = "port";
		o.default = "3031";
		o.rmempty = false;

		o = s.option(form.DummyValue, "_status", _("Status"));
		o.rawhtml = true;
		o.default = running
			? '<span style="color:#2e7d32">● ' + _("Running") + "</span>"
			: '<span style="color:#c62828">● ' + _("Stopped") + "</span>";

		o = s.option(form.Button, "_open", _("Panel"));
		o.inputtitle = _("Open Beacon panel");
		o.inputstyle = "apply";
		o.onclick = function() {
			var port = uci.get("beacon", "main", "port") || "3031";
			window.open("http://" + window.location.hostname + ":" + port + "/", "_blank");
		};

		o = s.option(form.DummyValue, "_version", _("Version"));
		o.rawhtml = true;
		o.default = '<span id="beacon-version">…</span>';

		o = s.option(form.DummyValue, "_uptime", _("Uptime"));
		o.rawhtml = true;
		o.default = '<span id="beacon-uptime">' + (running ? "…" : "—") + '</span>';

		o = s.option(form.DummyValue, "_update", _("Update"));
		o.rawhtml = true;
		o.default = '<span id="beacon-update">' + _("Checking…") + '</span>';

		o = s.option(form.DummyValue, "_github", "GitHub");
		o.rawhtml = true;
		o.default = '<a href="https://github.com/chungccc/beacon" target="_blank" rel="noopener">github.com/chungccc/beacon</a>';

		var port = uci.get("beacon", "main", "port") || "3031";
		fetch("http://" + window.location.hostname + ":" + port + "/api/status")
			.then(function(r) { return r.json(); })
			.then(function(st) {
				BEACON_VERSION = st.version || null;
				var v = document.getElementById("beacon-version");
				if (v) v.textContent = BEACON_VERSION ? "v" + BEACON_VERSION : "—";
				var u = document.getElementById("beacon-uptime");
				if (u) u.textContent = (st.uptime_sec != null) ? fmtUptime(st.uptime_sec) : "—";
			}).catch(function() {
				var v = document.getElementById("beacon-version");
				if (v) v.textContent = "—";
				var u = document.getElementById("beacon-uptime");
				if (u) u.textContent = "—";
			}).then(function() {
				return fetch("https://api.github.com/repos/chungccc/beacon/releases/latest");
			})
			.then(function(r) { return r.json(); })
			.then(function(rel) {
				var el = document.getElementById("beacon-update");
				if (!el) return;
				if (!BEACON_VERSION) { el.textContent = "—"; return; }
				if (rel && rel.tag_name && newerVersion(rel.tag_name, BEACON_VERSION))
					el.innerHTML = '<a href="' + rel.html_url + '" target="_blank" rel="noopener">' +
						_("New version available:") + " " + rel.tag_name + "</a>";
				else
					el.textContent = _("Up to date");
			}).catch(function() {
				var el = document.getElementById("beacon-update");
				if (el) el.textContent = "—";
			});

		return m.render();
	},

	handleSaveApply: function(ev, mode) {
		return this.super("handleSaveApply", [ ev, mode ]).then(function() {
			ui.addNotification(null, E("p", _("Settings applied. Beacon restarts automatically.")), "info");
		});
	}
});
