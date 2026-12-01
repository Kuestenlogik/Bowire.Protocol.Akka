// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0
//
// The cluster's members (#127): a viewer for Cluster/Members answers. A row
// per node with its status, roles and app version; unreachable nodes, the
// leader, the role leaders and the node answering are marked. It follows
// Cluster/Events and reads Cluster/Members again on a change, so the view
// always shows the cluster's own state rather than one pieced together from
// events. Every read goes through the plugin's own calls, as the CLI or MCP
// would make them.
(function () {
    'use strict';

    var KIND = 'akka.cluster-members';

    function prefix() {
        var cfg = window.__BOWIRE_CONFIG__ || {};
        return cfg.prefix || '';
    }

    function el(tag, cls, text) {
        var e = document.createElement(tag);
        if (cls) e.className = cls;
        if (text !== undefined && text !== null) e.textContent = text;
        return e;
    }

    function parse(data) {
        if (data && typeof data === 'object') return data;
        try { return JSON.parse(data); } catch (e) { return null; }
    }

    function badge(cls, text, title) {
        var b = el('span', 'akka-members-badge ' + cls, text);
        if (title) b.title = title;
        return b;
    }

    function plural(n, one, many) { return n + ' ' + (n === 1 ? one : many); }

    function mount(container, ctx) {
        var host = (ctx && ctx.host) || { fetch: window.fetch.bind(window) };
        var root = el('div', 'akka-members');
        var summary = el('div', 'akka-members-summary');
        var table = el('table', 'akka-members-table');
        var head = el('thead');
        var headRow = el('tr');
        ['Node', 'Status', 'Roles', 'Version'].forEach(function (h) { headRow.appendChild(el('th', null, h)); });
        head.appendChild(headRow);
        var body = el('tbody');
        table.appendChild(head);
        table.appendChild(body);
        root.appendChild(summary);
        root.appendChild(table);
        container.appendChild(root);

        var live = null;
        var closed = false;
        var following = false;

        async function members() {
            var resp = await host.fetch(prefix() + '/api/invoke', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ protocol: 'akka', service: 'Cluster', method: 'Members', messages: ['{}'] })
            });
            var result = await resp.json();
            return parse(result && result.response);
        }

        function show(state) {
            body.textContent = '';
            if (!state || !Array.isArray(state.members)) {
                summary.textContent = (state && state.reason) || 'No cluster to show.';
                table.hidden = true;
                return;
            }
            table.hidden = false;
            // Which roles each node leads.
            var leads = Object.create(null);
            Object.keys(state.roleLeaders || {}).forEach(function (role) {
                var at = state.roleLeaders[role];
                if (at) (leads[at] = leads[at] || []).push(role);
            });
            var sorted = state.members.slice().sort(function (a, b) { return a.address < b.address ? -1 : a.address > b.address ? 1 : 0; });
            var unreachable = 0;
            sorted.forEach(function (m) {
                var tr = el('tr', 'akka-members-row' + (m.reachable === false ? ' is-unreachable' : ''));
                tr.dataset.address = m.address;
                var node = el('td');
                node.appendChild(el('span', 'akka-members-dot is-' + m.status));
                node.appendChild(el('span', 'akka-members-address', m.address));
                if (m.address === state.self) node.appendChild(badge('akka-members-self', 'this node', 'The node answering'));
                if (m.address === state.leader) node.appendChild(badge('akka-members-leader', 'leader', 'The cluster’s leader'));
                (leads[m.address] || []).forEach(function (role) {
                    node.appendChild(badge('akka-members-leader', role + ' leader', 'Leader of the role ' + role));
                });
                if (m.reachable === false) {
                    unreachable++;
                    node.appendChild(badge('akka-members-unreachable', 'unreachable', 'The node answering cannot reach it'));
                }
                tr.appendChild(node);
                tr.appendChild(el('td', null, m.status));
                tr.appendChild(el('td', null, (m.roles || []).join(', ')));
                tr.appendChild(el('td', null, m.appVersion || ''));
                body.appendChild(tr);
            });
            var parts = [plural(sorted.length, 'member', 'members')];
            if (unreachable > 0) parts.push(unreachable + ' unreachable');
            parts.push(state.leader ? 'leader ' + state.leader : 'no leader');
            summary.textContent = parts.join(' · ');
        }

        // A change: read the members again, once per frame however many
        // events came in it.
        var scheduled = false;
        function changed() {
            if (scheduled) return;
            scheduled = true;
            requestAnimationFrame(async function () {
                scheduled = false;
                try {
                    var state = await members();
                    if (!closed) show(state);
                } catch (e) {
                    summary.textContent = 'Could not read the members again.';
                }
            });
        }

        async function follow() {
            if (following || !host.subscribeSse) return;
            following = true;
            var messages = JSON.stringify(['{}']);
            var url = prefix() + '/api/invoke/stream?protocol=akka&service=Cluster&method=Events&messages=' + encodeURIComponent(messages);
            var stream = host.subscribeSse(url);
            live = stream;
            try {
                for await (var envelope of stream) {
                    if (closed) return;
                    var data = parse(envelope && envelope.data);
                    if (data && data.__bowireStreamError) return;
                    changed();
                }
            } catch (e) {
                // The stream ended; the view stays as last read.
            }
        }

        (async function () {
            try {
                for await (var frame of ctx.frames$) {
                    if (closed) return;
                    show(parse(frame && frame.data));
                    follow();
                }
            } catch (e) {
                // Unmounted.
            }
        })();

        return function () {
            closed = true;
            if (live && live.return) { try { live.return(); } catch (e) { /* closing */ } }
            root.remove();
        };
    }

    var framework = window.BowireExtensions || window.__bowireExtFramework;
    if (!framework || typeof framework.register !== 'function') {
        console.warn('[akka-cluster-members] extension framework not present; skipping registration');
        return;
    }
    framework.register({
        id: 'kuestenlogik.akka-cluster-members',
        bowireApi: '1.x',
        kind: KIND,
        viewer: {
            label: 'Cluster members',
            icon: 'network',
            selectionMode: 'single',
            mount: mount
        }
    });
})();
