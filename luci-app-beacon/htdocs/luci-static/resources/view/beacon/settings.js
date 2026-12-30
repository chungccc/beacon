"use strict";
"require view";
"require form";
"require uci";
"require rpc";
"require ui";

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

		return m.render();
	},

	handleSaveApply: function(ev, mode) {
		return this.super("handleSaveApply", [ ev, mode ]).then(function() {
			ui.addNotification(null, E("p", _("Settings applied. Beacon restarts automatically.")), "info");
		});
	}
});
