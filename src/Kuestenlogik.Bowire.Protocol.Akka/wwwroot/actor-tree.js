// Copyright 2026 Küstenlogik
// SPDX-License-Identifier: Apache-2.0
//
// The actor tree (#100): a viewer for Tree/Children answers. It shows the
// page it was given, loads an actor's children when it is expanded, a page
// at a time with "show more", and follows starts, stops and restarts live
// through Lifecycle/Events where the host publishes them. Every read goes
// through the plugin's own calls, as the CLI or MCP would make them: the
// widget API's ctx.host.invoke and invokeStream (Bowire 2.14).
(function () {
    'use strict';

    var KIND = 'akka.actor-tree';
    var PAGE_SIZE = 200;

    function el(tag, cls, text) {
        var e = document.createElement(tag);
        if (cls) e.className = cls;
        if (text !== undefined && text !== null) e.textContent = text;
        return e;
    }

    function simpleName(type) {
        if (!type) return '';
        var cut = Math.max(type.lastIndexOf('.'), type.lastIndexOf('+'));
        return cut < 0 ? type : type.substring(cut + 1);
    }

    function parse(data) {
        if (data && typeof data === 'object') return data;
        try { return JSON.parse(data); } catch (e) { return null; }
    }

    function parentOf(path) {
        var cut = path.lastIndexOf('/');
        return cut <= 0 ? '/' : path.substring(0, cut);
    }

    function fromRoot(path) {
        // akka://Harbor/user/dock-1 → /user/dock-1
        var scheme = path.indexOf('://');
        if (scheme < 0) return path;
        var slash = path.indexOf('/', scheme + 3);
        return slash < 0 ? '/' : path.substring(slash);
    }

    function mount(container, ctx) {
        var host = ctx.host;
        // No theme of its own: the workbench's variables reach the tree, and
        // a data-theme here would pin them to one mode.
        var root = el('div', 'akka-tree');
        var status = el('div', 'akka-tree-status');
        var list = el('ul', 'akka-tree-list');
        list.setAttribute('role', 'tree');
        root.appendChild(status);
        root.appendChild(list);
        container.appendChild(root);

        // path → { li, childList, expanded, loaded }
        var nodes = Object.create(null);
        var rootPath = null;
        var live = null;
        var closed = false;

        async function children(path, pageToken) {
            var body = { path: path, pageSize: PAGE_SIZE };
            if (pageToken) body.pageToken = pageToken;
            var result = await host.invoke({ protocol: 'akka', service: 'Tree', method: 'Children', messages: [JSON.stringify(body)] });
            return parse(result && result.response) || { nodes: [] };
        }

        function badge(cls, text, title) {
            var b = el('span', 'akka-tree-badge ' + cls, text);
            if (title) b.title = title;
            return b;
        }

        // Actions on a node (#124): each opens one of the plugin's methods
        // in the workbench with the request filled in, and the user runs it.
        // Only where the host can open a method (Bowire 2.12, #1083) and
        // only those that apply: watching needs a tap, Tell the policy.
        var open = ctx && ctx.workbench && typeof ctx.workbench.open === 'function'
            ? function (service, method, body) {
                ctx.workbench.open({ protocol: 'akka', service: service, method: method, body: body });
            }
            : null;

        function action(label, title, run) {
            var b = el('button', 'akka-tree-action', label);
            b.type = 'button';
            b.title = title;
            b.addEventListener('click', function (e) { e.stopPropagation(); run(); });
            return b;
        }

        function actions(node) {
            var box = el('span', 'akka-tree-actions');
            var path = fromRoot(node.path);
            if (node.tapped) {
                box.appendChild(action('watch', 'Watch its messages: Tap/MonitorMessages for ' + path,
                    function () { open('Tap', 'MonitorMessages', { paths: [path] }); }));
                if (node.children > 0) {
                    box.appendChild(action('watch all', 'Watch its messages and its descendants’: Tap/MonitorMessages for ' + path + ' and ' + path + '/*',
                        function () { open('Tap', 'MonitorMessages', { paths: [path, path + '/*'] }); }));
                }
                box.appendChild(action('mailbox', 'Look into its mailbox: Tap/Mailboxes for ' + path,
                    function () { open('Tap', 'Mailboxes', { path: path, head: 20 }); }));
            }
            if (node.tellAllowed) {
                box.appendChild(action('tell', 'Send it a message: Tap/Tell to ' + path,
                    function () { open('Tap', 'Tell', { path: path }); }));
            }
            return box;
        }

        function renderRow(node) {
            var li = el('li', 'akka-tree-node');
            li.setAttribute('role', 'treeitem');
            li.dataset.path = node.path;
            var row = el('div', 'akka-tree-row');
            var caret = el('button', 'akka-tree-caret', node.children > 0 ? '▸' : '');
            caret.type = 'button';
            caret.disabled = node.children === 0;
            caret.setAttribute('aria-label', 'Expand ' + node.name);
            row.appendChild(caret);
            row.appendChild(el('span', 'akka-tree-name', node.name));
            // #162 - the names the host gave the actor (Akka.Hosting's ActorRegistry keys).
            if (Array.isArray(node.names)) {
                node.names.forEach(function (n) {
                    row.appendChild(badge('akka-tree-named', n, 'Named ' + n + ' by the host'));
                });
            }
            if (node.actorType) {
                var type = el('span', 'akka-tree-type', simpleName(node.actorType));
                type.title = node.actorType;
                row.appendChild(type);
            }
            if (node.children > 0) row.appendChild(badge('akka-tree-count', String(node.children), node.children + ' children'));
            if (node.mailboxDepth > 0) row.appendChild(badge('akka-tree-depth', '✉ ' + node.mailboxDepth, node.mailboxDepth + ' messages waiting'));
            if (node.restarts > 0) row.appendChild(badge('akka-tree-restarts', '↻ ' + node.restarts, 'Restarted ' + node.restarts + ' times'));
            if (node.tapped) row.appendChild(badge('akka-tree-tapped', 'tap', 'Its messages can be watched with Tap/MonitorMessages'));
            if (node.tellAllowed) row.appendChild(badge('akka-tree-tell', 'tell', 'The host allows Tell to it'));
            if (open && (node.tapped || node.tellAllowed)) row.appendChild(actions(node));
            row.title = node.path;
            li.appendChild(row);

            var childList = el('ul', 'akka-tree-list');
            childList.setAttribute('role', 'group');
            childList.hidden = true;
            li.appendChild(childList);

            var entry = nodes[node.path] || {};
            entry.li = li;
            entry.childList = childList;
            entry.caret = caret;
            entry.expanded = !!entry.expanded;
            nodes[node.path] = entry;

            caret.addEventListener('click', function () { toggle(node.path); });
            if (entry.expanded && node.children > 0) {
                // Re-rendered after a change: open again what was open.
                entry.expanded = false;
                toggle(node.path);
            }
            return li;
        }

        async function fill(target, path, pageToken) {
            var page;
            try {
                page = await children(path, pageToken);
            } catch (e) {
                status.textContent = 'Could not load the children of ' + path + '.';
                return;
            }
            if (closed) return;
            if (!pageToken) target.textContent = '';
            append(target, path, page);
        }

        // A page's rows, and "show more" where the actor has further children.
        // An actor without any says so (#135): it may have none, or they
        // stopped since its count was read.
        function append(target, path, page) {
            var more = target.querySelector(':scope > .akka-tree-more');
            if (more) more.remove();
            var rows = page.nodes || [];
            if (rows.length === 0 && !page.nextPageToken && !target.querySelector(':scope > .akka-tree-node')) {
                target.appendChild(el('li', 'akka-tree-empty', 'No children.'));
                return;
            }
            rows.forEach(function (n) { target.appendChild(renderRow(n)); });
            if (page.nextPageToken) {
                var li = el('li', 'akka-tree-more');
                var button = el('button', 'akka-tree-more-button', 'Show more');
                button.type = 'button';
                button.addEventListener('click', function () { fill(target, path, page.nextPageToken); });
                li.appendChild(button);
                target.appendChild(li);
            }
        }

        function toggle(path) {
            var entry = nodes[path];
            if (!entry || !entry.childList) return;
            entry.expanded = !entry.expanded;
            entry.caret.textContent = entry.expanded ? '▾' : '▸';
            entry.li.setAttribute('aria-expanded', entry.expanded ? 'true' : 'false');
            entry.childList.hidden = !entry.expanded;
            if (entry.expanded) fill(entry.childList, path, null);
        }

        // A start, stop or restart under an open actor: read that actor's
        // children again, once per frame however many events came in it.
        var stale = Object.create(null);
        var scheduled = false;
        function changed(event) {
            if (!event || !event.path) return;
            stale[parentOf(fromRoot(event.path))] = true;
            if (scheduled) return;
            scheduled = true;
            requestAnimationFrame(function () {
                scheduled = false;
                var parents = Object.keys(stale);
                stale = Object.create(null);
                parents.forEach(function (parent) {
                    if (parent === rootPath) { fill(list, rootPath, null); return; }
                    var entry = nodes[parent];
                    if (entry && entry.expanded) fill(entry.childList, parent, null);
                });
            });
        }

        // Leaving the loop (return) stops the stream; so does stop() for a
        // stream that is waiting for its next frame.
        function stop() {
            if (live) { try { live.return(); } catch (e) { /* closing */ } }
            live = null;
        }

        async function follow(path) {
            stop();
            var pattern = path === '/' ? '*' : path + '/*';
            var stream = null;
            try {
                stream = host.invokeStream({ protocol: 'akka', service: 'Lifecycle', method: 'Events', messages: [JSON.stringify({ paths: [pattern] })] });
                live = stream;
                for await (var frame of stream) {
                    if (closed || live !== stream) return;
                    // Without telemetry the plugin answers with one error
                    // frame: Bowire hands it on as the frame's error, its
                    // data still the __bowireStreamError envelope.
                    var data = parse(frame && frame.data);
                    var error = (frame && frame.error) || (data && data.__bowireStreamError);
                    if (error) {
                        status.textContent = error.kind === 'not-configured'
                            ? 'Live updates need akka.actor.telemetry.enabled = on in the host.'
                            : 'Live updates stopped' + (error.message ? ': ' + error.message : '.');
                        return;
                    }
                    changed(data);
                }
            } catch (e) {
                // The call failed after the frames before it: say so, the
                // tree stays as last read.
                if (!closed && live === stream) {
                    status.textContent = 'Live updates stopped' + (e && e.message ? ': ' + e.message : '.');
                }
            }
        }

        function show(page) {
            if (!page || !page.parent) {
                status.textContent = 'No such actor.';
                list.textContent = '';
                return;
            }
            status.textContent = '';
            rootPath = page.parent.path || '/';
            list.textContent = '';
            // The root's two guardians: /user open, /system closed.
            if (rootPath === '/') (nodes['/user'] = nodes['/user'] || {}).expanded = true;
            append(list, rootPath, page);
            follow(rootPath);
        }

        (async function () {
            try {
                for await (var frame of ctx.frames$) {
                    if (closed) return;
                    show(parse(frame && frame.data));
                }
            } catch (e) {
                // Unmounted.
            }
        })();

        return function () {
            closed = true;
            stop();
            root.remove();
        };
    }

    var framework = window.BowireExtensions || window.__bowireExtFramework;
    if (!framework || typeof framework.register !== 'function') {
        console.warn('[akka-tree] extension framework not present; skipping registration');
        return;
    }
    framework.register({
        id: 'kuestenlogik.akka-tree',
        bowireApi: '1.x',
        kind: KIND,
        viewer: {
            label: 'Actor tree',
            icon: 'list-tree',
            selectionMode: 'single',
            mount: mount
        }
    });
})();
