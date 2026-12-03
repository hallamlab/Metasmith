import groovy.json.JsonOutput
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

class Orchestrator {
    // Reserved index key carrying a leaf's canonical instance_id from the
    // Python given-lineage seed. postIn relocates it to index[<name>] and
    // strips it, so it never propagates as a lineage key. Kept in lockstep
    // with workflow.py's given-seed (SELF_ID_KEY).
    public static final String SELF_ID_KEY = "__self__"

    // Reserved index keys the task reads and nothing downstream may see.
    // FILES is the staged path per slot; PROV is the per-item index maps
    // behind those paths, kept un-flattened so a protocol can ask which item
    // of one grouped slot another descends from. Both are added on the way
    // into a task and stripped on the way out (_debatch) -- leaving either in
    // would propagate it through every descendant index forever and put a
    // nested value into promoted shard manifests. Kept in lockstep with
    // models/lineage.py's LinPayload.FILES_KEY / PROV_KEY.
    public static final String FILES_KEY = "FILES"
    public static final String PROV_KEY = "PROV"
    // KEY is the member's cache key, stamped by _route before submission and
    // read by the task to name and promote its products. Kept in lockstep
    // with LinPayload.KEY_KEY.
    public static final String KEY_KEY = "KEY"
    // SIBS is the sibling chain _post extends on every produced item: one
    // level [stream, post, by, n, i] per hop, saying the item was posted into
    // `stream` by post number `post`, whose member was grouped by `by` and
    // delivered n items into this slot, of which this is ordinal i. A member
    // inherits its by-item's chain, so the chain records how the item fanned
    // out below every member it descends through. It is the only count early
    // release trusts, because no plan-time count exists: outputs are globs
    // and a fork's unwritten group emits only a ZERO_MARK file. It rides the
    // member index into the task and back out, and is stripped from PROV and
    // publish so no cache key or manifest ever sees it. Kept in lockstep with
    // LinPayload.SIBS_KEY.
    public static final String SIBS_KEY = "SIBS"
    // CASES is the list of cases an item serves, in a run of more than one
    // case. postIn seeds it from the given-lineage file, a member takes it from
    // its items (_caseMembers), and _post copies it onto every product. An
    // item without it serves every case. Kept in lockstep with
    // LinPayload.CASES_KEY.
    public static final String CASES_KEY = "CASES"
    public static final List RESERVED_KEYS = [FILES_KEY, PROV_KEY, KEY_KEY, SIBS_KEY, CASES_KEY]
    // A fork task marks each group it did not write with an empty file whose
    // name carries this after the position, so the group's optional output
    // still emits. _post records it as a zero post and posts nothing. Kept in
    // lockstep with payload.ZERO_MARK.
    public static final String ZERO_MARK = ".~0."
    // Where a product read off a manifest and never placed claims to live. No
    // such directory exists, so nothing can read it or delete through it.
    public static final String ABSENT_DIR = ".msm-absent"

    // Raised when a stream `classify()` proved to be a descendant of the
    // by-stream delivers an item whose index does not carry the by-key.
    //
    // Thrown rather than logged because the alternative is invisible: a
    // dropped item makes the join emit nothing, an empty channel is not an
    // error in nextflow, and the DAG simply ends early with every submitted
    // task at exit 0. Two production runs lost days to exactly that -- one
    // truncated a nine-step workflow after seven steps, one lost 2 of 34 group
    // members -- and in both the only trace was a `_dispatchLog` row nothing
    // reads. A task that is never created cannot fail, so no error strategy
    // can see it.
    static class LineageViolation extends RuntimeException {
        LineageViolation(String message) { super(message) }
    }

    // The lineage-only view of a task's output index, used by _debatch on the
    // way out of every process.
    //
    // Returns a fresh map and never writes to its argument. A process
    // declaring N output tuples binds the SAME index object to all N output
    // channels, and each channel is a separate dataflow operator on its own
    // thread, so this runs N times over one unsynchronized LinkedHashMap. The
    // in-place remove() this replaced therefore raced its sibling streams and
    // _post's `[:]+index` read, and a lost race there does not corrupt the map
    // visibly -- it yields an EMPTY copy, whose product reaches the next
    // o.group carrying only its own key and is dropped for lineage violation,
    // taking the branch of the DAG below it with it. Concurrent readers of a
    // map nobody writes to are safe; that is the whole fix.
    //
    // Shallow by design. The value lists are shared by reference across many
    // descendant indexes (_collateBatch and _post both copy shallowly) and no
    // production path mutates one.
    public static Map stripReserved(index) {
        return index.findAll((k, v) -> !(k in RESERVED_KEYS))
    }

    private Map index_history
    private Map child2parent
    private def one_null
    private List _dispatchLog
    private Map cases_of = [:]
    private List all_cases = []
    // The cases each item hash serves, written as items are posted, so early
    // release can read the cases of a join key's root item. A descendant
    // arrives only after its root was posted, so the read always finds it.
    private Map hash_cases
    // The cases each post serves, as "<stream>#<post>", for a post whose step
    // serves some cases only. A post missing here serves every case.
    private Map post_cases
    private List served_now = null

    // The release registries. Written only by the workflow body (group, post,
    // postIn, mix), read only by operator closures, and the seal between the
    // two is what makes a read see every write: a producer posted after a
    // consumer's group() still counts, because nothing reads before o.seal().
    // That ordering rests on Nextflow starting data flow only after the body
    // returns, which is an implementation invariant and not a documented
    // contract, so a read before the seal throws instead of trusting it.
    //
    // posts_of[name] lists every post into `name` as [post, by]. A post takes
    // the group_by of the group() into `name` it follows, which codegen always
    // emits immediately before it; a postIn, or a post with no group, has
    // none. routes caches _routes.
    private Map group_by_of
    private Map pending_by
    private Map posts_of
    private Map routes
    // The posts a member left empty, "<stream>#<post>" -> [[chain, index,
    // cases]], with the member's sibling chain and lineage. Early release
    // counts such a post as delivered for that member's node.
    private Map zero_posts
    private volatile boolean sealed = false

    // The workflow's channels, by codegen's name for each. Codegen wires each step
    // in a script function (see nextflow_codegen), and a function cannot bind the
    // workflow body's variables.
    public final Map ch = [:]

    // The run's footprint (`footprint`). A probe pass runs no process: every
    // member is answered from its shard's manifest, or by a stand-in per output
    // when it has none, and logged, so `caching.footprint.plan_skips` can tell
    // which deleted products the real pass needs. A real pass deletes each
    // product no target names once every step reading it has closed and every
    // member that read it has delivered.
    private boolean probing = false
    private boolean deleting = false
    private Map footprint_cfg = [:]
    private Set keep_streams = [] as Set
    private Map readers_of = [:]
    private Set pull_orders = null
    private final Map products = new java.util.concurrent.ConcurrentHashMap()
    private final Map products_of = new java.util.concurrent.ConcurrentHashMap()
    private final Map pending_reads = new java.util.concurrent.ConcurrentHashMap()
    private final Map inflight = new java.util.concurrent.ConcurrentHashMap()
    private final Set closed_steps = java.util.concurrent.ConcurrentHashMap.newKeySet()
    private static final String GROUP_BY_CONFLICT = "\u0000conflict"
    private static final Map NO_ROUTE = [:]

    Orchestrator(one_null) {
        this.index_history = new java.util.concurrent.ConcurrentHashMap()
        this.child2parent = new java.util.concurrent.ConcurrentHashMap()
        this.one_null = one_null
        this._dispatchLog = Collections.synchronizedList(new ArrayList())
        this.group_by_of = new java.util.concurrent.ConcurrentHashMap()
        this.pending_by = new java.util.concurrent.ConcurrentHashMap()
        this.posts_of = new java.util.concurrent.ConcurrentHashMap()
        this.routes = new java.util.concurrent.ConcurrentHashMap()
        this.hash_cases = new java.util.concurrent.ConcurrentHashMap()
        this.post_cases = new java.util.concurrent.ConcurrentHashMap()
        this.zero_posts = new java.util.concurrent.ConcurrentHashMap()
    }

    // Called once, before any group. `cfg`:
    //   probe        true for the probe pass
    //   delete       false keeps every intermediate
    //   keep         the streams whose items are never deleted (targets)
    //   readers      each stream's reading steps, by order
    //   cache_root   where the shards are, in this process's coordinates
    //   skip         the skip file the real pass reads (`caching.footprint`)
    //   run          this run's lease holder id (`caching.leases`), empty for none
    //   helper       the command that runs metasmith.caching.invocation
    //   probe_log, deleted_log
    public void footprint(Map cfg) {
        this._assertUnsealed("footprint")
        this.footprint_cfg = cfg
        this.probing = cfg.probe?.toString() == 'true'
        this.deleting = cfg.delete == true && !this.probing
        // cfg comes from JsonSlurper, whose lazy maps fail when Nextflow's threads
        // iterate them (`this.keys is null`), so hold plain copies.
        this.keep_streams = new HashSet((cfg.keep ?: []).collect { it as String })
        this.readers_of = new HashMap((cfg.readers ?: [:]).collectEntries { k, v -> [(k as String), new ArrayList(v as List)] })
    }

    public boolean isProbing() {
        return this.probing
    }

    // The pull steps this launch runs, as the launch wrote them after checking the
    // image store. No file means every pull runs.
    public void pulls(f) {
        if (f.exists()) {
            this.pull_orders = new HashSet(new groovy.json.JsonSlurper().parseText(f.text).collect { it as Integer })
        }
    }

    public boolean pulling(int order) {
        return this.pull_orders == null || order in this.pull_orders
    }

    // The product stream of a pull this launch skips: empty, and holding nothing back.
    public def skipped(name) {
        return new Tuple2(name, this.one_null.filter(x -> false))
    }

    // The last statement of the workflow body.
    public void seal() {
        this.sealed = true
    }

    private void _assertUnsealed(String what) {
        if (this.sealed) {
            throw new IllegalStateException(
                "Orchestrator: ${what} after o.seal(). Every group, post, postIn "
                + "and mix call belongs in the workflow body, before o.seal()."
            )
        }
    }

    private void _assertSealed(String what) {
        if (!this.sealed) {
            throw new IllegalStateException(
                "Orchestrator: ${what} was read before o.seal(). The workflow "
                + "body must end with o.seal(), so that no early-release "
                + "decision is made from a registry the body is still writing."
            )
        }
    }

    private synchronized List _countPost(String name, String by, List served = null) {
        this._assertUnsealed("post of [${name}]")
        def posts = this.posts_of.computeIfAbsent(name, (x) -> Collections.synchronizedList(new ArrayList()))
        def post = [posts.size() + 1, by]
        posts.add(post)
        if (served != null) this.post_cases["${name}#${post[0]}" as String] = served
        return post
    }

    // [by, served] of the group() into `name` the next post follows.
    private synchronized List _takeGroupBy(String name) {
        def queue = this.pending_by.get(name)
        return (queue == null || queue.isEmpty()) ? [null, null] : queue.remove(0)
    }

    private synchronized void _recordGroupBy(String target, String by, List served) {
        this._assertUnsealed("group into [${target}]")
        def prev = this.group_by_of.putIfAbsent(target, by)
        if (prev != null && prev != by) this.group_by_of[target] = GROUP_BY_CONFLICT
        this.pending_by.computeIfAbsent(target, (x) -> []).add([by, served])
    }

    // Which posts a key's items of `stream` can arrive through, as
    // [root: <stream>, expected: {by-stream: ["<stream>#<post>", ...]}]: the
    // posts that consume each by-stream on the way down from the root. Every
    // post of `stream` is a route, and so is every post of each stream one of
    // them was grouped by, up to the posts grouped by `key` or by an ancestor
    // of it, whichever comes first; that stream is the root, and there must be
    // exactly one. A post grouped by nothing (a given, or a post with no
    // group) is a route nothing can count, so the stream has no route and
    // only flushes at close. In a run of several cases such a post is listed
    // in `givens` instead, and blocks only the keys whose cases it serves.
    private Map _routes(String stream, String key) {
        this._assertSealed("the routes of [${stream}] under [${key}]")
        def cached = this.routes.computeIfAbsent("${stream}\u0000${key}" as String, (x) -> {
            def expected = [:]
            def givens = []
            def roots = new HashSet()
            def visited = new HashSet()
            def todo = [stream]
            while (!todo.isEmpty()) {
                def m = todo.remove(todo.size() - 1)
                if (!visited.add(m)) continue
                def posts = this.posts_of.get(m)
                if (m == key || this.isParent(m as String, key) || posts == null || posts.isEmpty()) return NO_ROUTE
                for (p : new ArrayList(posts)) {
                    def by = p[1]
                    if (by == null) {
                        if (this.all_cases.isEmpty()) return NO_ROUTE
                        givens.add("${m}#${p[0]}" as String)
                        continue
                    }
                    expected.computeIfAbsent(by, (y) -> new HashSet()).add("${m}#${p[0]}" as String)
                    if (by == key || this.isParent(by as String, key)) roots.add(by)
                    else todo.add(by)
                }
            }
            return roots.size() == 1 ? [root: roots.first(), expected: expected, givens: givens] : NO_ROUTE
        })
        return cached.is(NO_ROUTE) ? null : cached
    }

    // A level is [stream, post, by, n, i], plus the member's cases in a run
    // of more than one case.
    private static boolean _isLevel(l) {
        return l instanceof List && (l.size() == 5 || l.size() == 6)
    }

    private boolean _serves(String post, List cases) {
        if (this.all_cases.isEmpty()) return true
        def served = this.post_cases.get(post)
        return served == null || served.any((c) -> c in cases)
    }

    // The cases of the root item an item of `name` is released under for
    // `key`. Every case when the run has one, or the root is untagged.
    private List _rootCases(String name, String key, Map index) {
        def route = this._routes(name, key)
        def hashes = (route == null) ? null : index[route.root]
        def tag = (hashes instanceof List && hashes.size() == 1) ? this.hash_cases.get(hashes[0]) : null
        return (tag == null) ? this.all_cases : tag
    }

    // The path an item may be released on for join key `key`: its chain from
    // the last level grouped by the route's root, or null when it may only
    // flush at close. The member at that level is the one member for the key
    // value (one per route); every later level is a fan-out below it. The item
    // must also carry exactly one `key` hash: a member that pulled in another
    // key's item stamps every output with both hashes, which fails this on
    // both sides.
    //
    // A root above `key` (assembly stats grouped by the read set, joined on
    // the assembly) also needs exactly one root hash. A key value carries
    // every root hash it descends from, and so does every item made from it,
    // so a key value that reached two root members marks each of their items
    // with both. One root hash therefore means one root member.
    //
    // The registry is read after the item checks, so an unstamped item (a
    // given, which may flow during the body) never reads it.
    private List _releasePath(String name, String key, Map index) {
        def chain = index[SIBS_KEY]
        if (!(chain instanceof List) || chain.isEmpty()) return null
        def hashes = index[key]
        if (!(hashes instanceof List) || hashes.size() != 1) return null
        def route = this._routes(name, key)
        if (route == null) return null
        def root_by = route.root
        if (root_by != key) {
            def root_hashes = index[root_by]
            if (!(root_hashes instanceof List) || root_hashes.size() != 1) return null
        }
        def root = chain.findLastIndexOf((l) -> _isLevel(l) && l[2] == root_by)
        if (root < 0) return null
        def path = new ArrayList(chain.subList(root, chain.size()))
        if (path[-1][0] != name) return null
        def expected = route.expected
        def wired = path.withIndex().every((l, j) -> {
            if (!_isLevel(l)) return false
            if (j > 0 && l[2] != path[j - 1][0]) return false
            if (!(l[3] instanceof Integer) || !(l[4] instanceof Integer) || l[4] < 0 || l[4] >= l[3]) return false
            return expected.get(l[2])?.contains("${l[0]}#${l[1]}" as String) ?: false
        })
        return wired ? path : null
    }

    // Whether `paths`, every one sharing its first `depth` levels, enumerate
    // everything the routes promise below a node of stream `parent`: each post
    // that consumes `parent`, each with one n, ordinals exactly 0..n-1, and
    // each of those whole in turn until the levels reach `stream`.
    //
    // In a run of several cases, `cases` are those of the node below which
    // the paths run. Only the posts serving one of them consume it, and one
    // node can make a member per case set (_caseMembers). So each post must
    // deliver members whose case sets split exactly the cases it owes the
    // node, and each member must be whole on its own.
    //
    // A post the node's member left empty counts as delivered once the member
    // recorded it as a zero post (_zeroed).
    private boolean _whole(List paths, int depth, String parent, String stream, Map expected, List cases, String root, String root_hash) {
        def want = expected.get(parent)?.findAll((p) -> this._serves(p as String, cases)) as Set
        if (want == null) return false
        def by_post = paths.groupBy((p) -> "${p[depth][0]}#${p[depth][1]}" as String)
        if (!want.containsAll(by_post.keySet())) return false
        def prefix = paths[0].subList(0, depth)
        if (!(want - by_post.keySet()).every((p) -> this._zeroed(p as String, prefix, root, root_hash, cases))) return false
        return by_post.every((post, ps) -> {
            def by_member = ps.groupBy((p) -> p[depth].size() > 5 ? p[depth][5] : null)
            if (!this.all_cases.isEmpty()) {
                def served = this.post_cases.get(post)
                def owed = cases.findAll((c) -> served == null || c in served) as Set
                def got = by_member.keySet().collectMany((cs) -> cs ?: [])
                if (got.size() != (got as Set).size() || (got as Set) != owed) return false
            }
            return by_member.every((member_cases, mps) -> {
                def ns = mps.collect((p) -> p[depth][3]).unique()
                if (ns.size() != 1) return false
                def n = ns[0] as int
                def by_ord = mps.groupBy((p) -> p[depth][4])
                if (by_ord.size() != n) return false
                def name = mps[0][depth][0]
                return by_ord.every((i, qs) -> {
                    if (name == stream) return qs.size() == 1 && qs[0].size() == depth + 1
                    if (qs.any((q) -> q.size() <= depth + 1)) return false
                    return this._whole(qs, depth + 1, name as String, stream, expected, member_cases ?: cases, root, root_hash)
                })
            })
        })
    }

    private Closure _wholeFor(String stream, String key) {
        return (List paths, List cases, Map index) -> {
            def route = this._routes(stream, key)
            if (route == null) return false
            def hs = index[route.root]
            return (hs instanceof List && hs.size() == 1)
                && route.givens.every((g) -> !this._serves(g as String, cases))
                && this._whole(paths, 0, route.root as String, stream, route.expected, cases, route.root as String, hs[0] as String)
        }
    }

    // Whether the member at the node `prefix` names, below the root item
    // `root_hash`, left `post` empty for every case the node owes it.
    private boolean _zeroed(String post, List prefix, String root, String root_hash, List cases) {
        def served = this.post_cases.get(post)
        def owed = cases.findAll((c) -> served == null || c in served) as Set
        def covered = new HashSet()
        for (z : new ArrayList(this.zero_posts.getOrDefault(post, []))) {
            def (chain, index, tag) = z
            def hs = index[root]
            if (!(hs instanceof List) || hs.size() != 1 || hs[0] != root_hash) continue
            def at = chain.findLastIndexOf((l) -> _isLevel(l) && l[2] == root)
            if (((at < 0) ? [] : chain.subList(at, chain.size())) != prefix) continue
            if (this.all_cases.isEmpty()) return true
            covered.addAll((tag instanceof List) ? tag : this.all_cases)
        }
        return !this.all_cases.isEmpty() && covered.containsAll(owed)
    }

    private void _recordZero(String post, Map index, List cases) {
        def chain = (index[SIBS_KEY] instanceof List) ? index[SIBS_KEY] : []
        def tag = (index[CASES_KEY] instanceof List) ? index[CASES_KEY] : cases
        this.zero_posts.computeIfAbsent(post, (x) -> Collections.synchronizedList(new ArrayList()))
            .add([chain, stripReserved(index), tag])
    }

    public List getDispatchLog() {
        return new ArrayList(this._dispatchLog)
    }

    private void _logDispatch(name, relation, by_hash, item_hash) {
        this._dispatchLog.add([name, relation, by_hash, item_hash])
    }

    // The lineage keys of an index, without the reserved entries. FILES holds
    // absolute task-workdir paths and PROV holds nested maps, so an unfiltered
    // render buries the one fact the reader needs -- which keys the item
    // actually carries -- under kilobytes of noise.
    private static String _renderLineage(index) {
        if (!(index instanceof Map)) return "${index}"
        return "${stripReserved(index)}"
    }

    public void seedParents(Map data) {
        data.each { k, parents ->
            def s = java.util.concurrent.ConcurrentHashMap.newKeySet()
            s.addAll(parents)
            this.child2parent[k] = s
        }
    }

    // Called once, before any postIn, so its maps are never written while
    // an operator reads them.
    public void seedCases(Map data) {
        this.cases_of = new HashMap(data)
        this.all_cases = data.values().flatten().unique().sort()
    }

    private List _casesOf(Map index) {
        def tag = index[CASES_KEY]
        return (tag instanceof List) ? tag : this.all_cases
    }

    private synchronized def registerIndexHistory(String name, Map index) {
        def hist = this.index_history.get(name, Collections.synchronizedList(new ArrayList())) // sets if $name not in index_history
        hist.add(index)
    }

    public List _post(streams, names, slot_ids, List cases = null) {
        // streams is a list of each of the channels produced:
        // output:
        //      tuple val(index),path("*i") <- stream 1
        //      tuple val(index),path("*j") <- stream 2
        // the index is then copied for multiple files.
        //
        // The on-channel per-file identity is md5("<slot_id>::<filename>"),
        // byte-identical to the canonical off-channel file id
        // (LinPayload.mint_file_id in Python). slot_ids[i] is the compile-time
        // slot identity threaded in by the generator (workflow.py). When it is
        // absent (null/empty) the channel name stands in, so the id stays
        // deterministic and per-file for direct/test callers.
        //
        // One incoming tuple is one member's whole delivery into this slot,
        // so its size is the sibling count the new chain level carries.
        // Nextflow emits a task's outputs once, on success, and a member runs
        // in exactly one of a process and its `_cached` twin, so no second
        // tuple for the same member can follow.
        def posts = names.collect { n ->
            def (by, served) = this._takeGroupBy(n as String)
            return this._countPost(n as String, by as String, (served ?: cases) as List)
        }
        return [names, streams, slot_ids, posts].transpose().collect((name, stream, slot_id, post) -> {
            def sid = (slot_id == null || slot_id == "") ? name : slot_id
            def (post_id, by) = post
            return new Tuple2(
                name,
                stream.flatMap((index, group) -> {
                    this._assertSealed("the post of [${name}]")
                    if (!(group instanceof List)) {
                        group = [group]
                    }
                    def written = group.findAll((x) -> !x.name.contains(ZERO_MARK))
                    if (written.isEmpty() && !group.isEmpty()) {
                        this._recordZero("${name}#${post_id}" as String, index as Map, cases)
                        return []
                    }
                    group = written
                    def n = group.size()
                    def chain = index[SIBS_KEY]
                    def producer = index[KEY_KEY]
                    return (0..<n).collect((i) -> {
                        def item = group[i]
                        // The batch position is where the member sat in the
                        // task that ran it, not part of what the file is.
                        // Mirrors LinPayload.canonical_output_name.
                        def cname = item.name.replaceFirst(/^\d+-/, "1-")
                        def v = "${sid}::${cname}".md5()
                        def out = [:] + index
                        out[name] = [v]
                        out.remove(SIBS_KEY)
                        out.remove(KEY_KEY)
                        if (cases != null && !(out[CASES_KEY] instanceof List)) out[CASES_KEY] = cases
                        if (by != null) {
                            def prior = (chain instanceof List) ? chain : []
                            // One by-item can make a member per case set
                            // (_caseMembers), so the level names the set.
                            def level = [name, post_id, by, n, i]
                            if (out[CASES_KEY] instanceof List) level = level + [out[CASES_KEY]]
                            out[SIBS_KEY] = prior + [level]
                        }
                        if (out[CASES_KEY] instanceof List) this.hash_cases[v] = out[CASES_KEY]
                        this.registerIndexHistory(name, out)
                        this._produced(v as String, item, name as String, producer, cname as String)
                        return [out, item]
                    })
                })
            )
        })
    }

    public List post(streams, names, slot_ids = null, List cases = null) {
        def sids = (slot_ids == null) ? names.collect { null } : slot_ids
        return this._post(_debatch(streams), names, sids, cases)
    }

    // `served`, in a run of several cases, is every case the given items serve.
    public List postIn(streams, names, List served = null) {
        // Leaves (given inputs). The per-file identity is the leaf's canonical
        // instance_id, threaded in from the Python given-lineage seed under
        // SELF_ID_KEY and relocated here to index[name] — byte-identical to
        // the off-channel instance_id (single point of provenance). Direct/test
        // callers that pass no seed fall back to the full-path md5 so the id
        // stays deterministic and per-file.
        names.each { n -> this._countPost(n as String, null, served) }
        return [names, streams].transpose().collect((name, stream) -> {
            return new Tuple2(
                name,
                stream.flatMap((index, group) -> {
                    if (!(group instanceof List)) {
                        group = [group]
                    }
                    return group.collect((item) -> {
                        index = [:]+index // copy the hashmap
                        index.remove(SIBS_KEY)
                        def self_id = index.remove(SELF_ID_KEY)
                        index[name] = (self_id != null) ? self_id : ["$item".md5()]
                        def tag = (self_id instanceof List && self_id.size() == 1) ? this.cases_of[self_id[0]] : null
                        if (tag != null) {
                            index[CASES_KEY] = tag
                            this.hash_cases[self_id[0]] = tag
                        }
                        this.registerIndexHistory(name, index)
                        return [index, item]
                    })
                })
            )
        })
    }

    // Replaces `[*process_call(...)]` in generated workflow.nf. Nextflow
    // 26's strict parser rejects the spread-in-list-literal form, so the
    // generator emits `o.asStreams(process_call(...))` instead. Handles both
    // single-output processes (returns a Channel) and multi-output ones
    // (returns an iterable ChannelOut).
    //
    // NOTHING INSERTED BETWEEN HERE AND _debatch MAY WRITE TO AN INDEX. The
    // streams returned by a multi-output process all carry the SAME index
    // object, so an operator added here -- a .map{} that stamps a key, a
    // .view{} that sorts a value for printing -- runs once per stream on its
    // own thread over one shared map, and the losing thread's product is
    // silently dropped downstream. Read freely; copy before you write.
    public List asStreams(out) {
        if (out instanceof Iterable) {
            def result = []
            for (ch in out) result << ch
            return result
        }
        return [out]
    }

    private def combineIndexes(indexes) {
        def combined_index = [:]
        // Reserved keys hold nested structures, not hash lists; unioning them
        // would be meaningless. Unreachable today (they are stripped before
        // anything re-enters here), but it makes "an index value is a list of
        // hashes" true locally instead of true by argument elsewhere.
        def keys = indexes.inject([:].keySet(), (result, i) -> result+i.keySet()) - RESERVED_KEYS // reduce
        for (key : keys) {
            // if any is missing, use the remainder
            // if remainder different, skip
            // if remainder same, add
            // def candidates = 
            combined_index[key] = indexes
            .collect(index -> index[key])
            .inject([], (all, values) -> values==null? all : all+values)
            .unique() // collect == map, findAll == filter
            // if (candidates.size()==1) {
            // } else if (candidates.size()>1) {
            //     combined_index[key] = 0
            // }
        }
        return combined_index
    }

    // One stream's bags inside one group() call, keyed by the join key's
    // hash, and the early-release bookkeeping over them. A key completes when
    // its items' release paths fill every route (`whole`); an item with no
    // path poisons the key, and a poisoned key waits for the close-flush.
    // Counting ordinals rather than bag size means a duplicate cannot stand
    // in for a missing file.
    //
    // A path names one file: one member made it, as ordinal i of its
    // delivery, below one chain of members each grouped by one item. So two
    // distinct files on one path, or any file for a key already released,
    // means a member was delivered twice. Both throw, whatever the timing:
    // the stamp made a promise the data broke, and continuing would be a
    // quietly wrong result.
    static class ReleaseBags {
        final String stream
        final String key
        private final Closure whole
        private final Map items = [:]
        private final Map seen = [:]
        private final Map paths = [:]
        private final Map owner = [:]
        private final Set poisoned = new HashSet()
        private final Set complete = new HashSet()

        ReleaseBags(String stream, String key, Closure whole) {
            this.stream = stream
            this.key = key
            this.whole = whole
        }

        // True when this item completes h. `cases` are those of h's root item.
        synchronized boolean add(h, item, String item_hash, List path, List cases) {
            if (this.seen.get(h)?.contains(item_hash)) return false
            if (this.complete.contains(h)) {
                throw new LineageViolation(
                    "stream [${this.stream}] delivered ${item[-1]} for [${this.key}] "
                    + "${h} after that key was released early as complete. Its "
                    + "sibling stamp promised every item of the key had arrived, "
                    + "so this one is missing from a group already sent "
                    + "downstream. Something upstream delivered one member twice."
                )
            }
            if (path != null) {
                def holder = this.owner.computeIfAbsent(h, x -> [:]).putIfAbsent(path, item)
                if (holder != null) {
                    throw new LineageViolation(
                        "stream [${this.stream}] delivered ${item[-1]} and ${holder[-1]} "
                        + "for [${this.key}] ${h} with one sibling stamp ${path}. A "
                        + "stamp names one file, so something upstream delivered one "
                        + "member twice."
                    )
                }
            }
            this.seen.computeIfAbsent(h, x -> new HashSet()).add(item_hash)
            this.items.computeIfAbsent(h, x -> []).add(item)
            if (this.poisoned.contains(h)) return false
            if (path == null) {
                this.poisoned.add(h)
                return false
            }
            def ps = this.paths.computeIfAbsent(h, x -> [])
            ps.add(path)
            if (this.whole.call(ps, cases, item[0])) {
                this.complete.add(h)
                return true
            }
            return false
        }

        synchronized boolean isComplete(h) {
            return this.complete.contains(h)
        }

        synchronized List bag(h) {
            return new ArrayList(this.items.getOrDefault(h, []))
        }

        // Every key the close-flush still owes, with its bag.
        synchronized Map incomplete() {
            return this.items
                .findAll((h, v) -> !this.complete.contains(h))
                .collectEntries((h, v) -> [h, new ArrayList(v)])
        }
    }

    private boolean isParent(String parent, String child) {
        if (parent==child) return false
        if (!(child in this.child2parent)) return false
        def parents = this.child2parent[child]
        if (parent in parents) return true
        return parents.any(p -> this.isParent(parent, p))
    }

    // Walk the parent graph from `name` and collect every transitive ancestor.
    private Set _collectAncestors(String name) {
        def result = new HashSet()
        def visited = new HashSet()
        def stack = [name]
        while (!stack.isEmpty()) {
            def cur = stack.remove(stack.size() - 1)
            if (visited.contains(cur)) continue
            visited.add(cur)
            def parents = this.child2parent.get(cur)
            if (parents == null) continue
            parents.each((p) -> {
                result.add(p)
                stack.add(p)
            })
        }
        return result
    }

    private Set _sharedAncestors(String a, String b) {
        if (a == b) return [] as Set
        return this._collectAncestors(a).intersect(this._collectAncestors(b))
    }

    // The shared ancestors no other shared ancestor descends from, sorted.
    // There can be several: a reference every sample was built against is as
    // near as the samples themselves.
    private List _nearestSharedAncestors(String a, String b) {
        def common = this._sharedAncestors(a, b)
        return common.findAll(c -> !common.any(d -> d != c && this.isParent(c, d))).sort()
    }

    // The ancestor a SIBLING join buckets on. Any shared ancestor gives a
    // correct join, because the member is then filtered on every nearest one.
    // The bucket only decides which items wait together, so prefer the key
    // the stream's producer was grouped by: that is the key its sibling
    // stamps name, and the only one it can be released early on. The raw
    // registry read is safe at body time, because codegen emits a producer's
    // group before any consumer's, and a stale answer only costs the early
    // release.
    private String _siblingJoinKey(String name, String by_name) {
        def hint = this.group_by_of.get(name)
        if (hint != null && hint in this._sharedAncestors(name, by_name)) return hint
        def nearest = this._nearestSharedAncestors(name, by_name)
        return nearest.isEmpty() ? null : nearest[0]
    }

    // Whether S item `x` shares a hash with by-item `b` on every nearest
    // shared ancestor both carry.
    private static boolean _agreesOn(List keys, Map x, Map b) {
        return keys.every((k) -> {
            def xs = x[k]
            def bs = b[k]
            return !(xs instanceof List) || !(bs instanceof List) || xs.any(h -> h in bs)
        })
    }

    // Classify a non-by stream's lineage relationship to the by-stream. Each
    // class drives a distinct dispatch path inside group(). Construction-time
    // (one call per stream per group() invocation), not per-item.
    private String classify(String name, String by_name) {
        if (this.isParent(name, by_name)) return "PARENT_OF_BY"
        if (this.isParent(by_name, name)) return "DESCENDANT_OF_BY"
        if (!this._sharedAncestors(name, by_name).isEmpty()) return "SIBLING"
        return "WILDCARD"
    }

    // A key leaves the moment it is provably whole, by the sibling stamps
    // (see ReleaseBags and _releasePath), and otherwise when its stream
    // closes. The close-flush through the `one_null` sentinel is
    // unconditional, and it has to be: `errorStrategy 'ignore'` is
    // process-wide (local.nf, slurm.nf), so a dropped task means a key whose
    // stamps never complete, and that must degrade to a late flush rather
    // than a hang.
    private def _grouped(by, streams, targets, List lanes = []) {
        def parents = streams.collect((k, s) -> k) as Set
        // The o.cases calls among this group's arguments ran just before it.
        def served = this.served_now
        this.served_now = null
        for (t : targets) {
            def existing = this.child2parent.get(t, java.util.concurrent.ConcurrentHashMap.newKeySet())
            existing.addAll(parents)
            this.child2parent[t] = existing
            this._recordGroupBy(t as String, by as String, served)
        }

        def original_order = streams.collect(s -> s[0]).withIndex().collectEntries((item, i) -> [item, i])
        def by_channel = streams.find(s -> s[0]==by)
        def (by_name, by_stream) = by_channel
        // println("g $by_name")

        def to_group = streams.findAll(stream -> {
            def (name, _stream) = stream
            return name!=by_name
        })

        // Classify each non-by stream once, up front. The result drives the
        // dispatch branch each stream takes in `to_group.collect` below.
        // Every branch emits ONE tuple per by-key carrying that key's whole
        // list of matched items — see the contract note on `_batch`.
        def stream_relations = [:]
        to_group.each { stream ->
            def (s_name, s_chan) = stream
            stream_relations[s_name] = this.classify(s_name, by_name)
        }

        def by_parsed = by_stream.map(item -> {
            def (index, value) = item
            def group_k = index[by_name]
            return [
                new Tuple3(group_k, by_name, [new Tuple2(index, value)])
            ]
        })

        return to_group
        .collect((stream) -> {
            def (name, _stream) = stream
            def relation = stream_relations[name]
            this._logDispatch(name, relation, null, null)

            if (relation == "PARENT_OF_BY") {
                // PARENT branch: a by-item names in idx[name] every parent
                // item it descends from -- one for a per-sample product, every
                // sample's for a coassembly -- and its member holds each of
                // them. A combine(by:0) on the whole list matched no single
                // parent item of a coassembly and emitted nothing.
                //
                // A parent item's own hash is its identity, so a by-item is
                // whole once every hash it names has arrived, and leaves then
                // without waiting on a stamp. A second, distinct item under
                // one hash breaks that identity and throws, whenever it
                // arrives; the close-flush sends whatever a by-item has when
                // a parent task was dropped.
                def _name = name
                def arrived = [:]
                def seen = [:]
                def waiting = []
                def waiting_on = [:]
                def member = (Map b) -> {
                    def union = [:]
                    b.hashes.each((h) -> arrived.getOrDefault(h, []).each((x) -> union.putIfAbsent("${x[-1]}".md5(), x)))
                    return new ArrayList(union.values())
                }
                def release = (List candidates) -> {
                    def out = []
                    candidates.each((b) -> {
                        if (b.done || !b.hashes.every((h) -> arrived.containsKey(h))) return
                        b.done = true
                        out.add([new Tuple3(b.key, _name, member(b))])
                    })
                    return out
                }
                return _stream.map((x) -> ["P", x])
                .mix(by_stream.map((x) -> ["B", x]))
                .concat(this.one_null)
                .flatMap((msg) -> {
                    if (msg == null) {
                        return waiting
                        .findAll((b) -> !b.done)
                        .collect((b) -> new Tuple2(b, member(b)))
                        .findAll((bm) -> bm[1].size() > 0)
                        .collect((bm) -> [new Tuple3(bm[0].key, _name, bm[1])])
                    }
                    def (side, item) = msg
                    def (_index, _value) = item
                    def hashes = _index[_name]
                    if (hashes == null || hashes.size() == 0) {
                        this._logDispatch(_name, "LINEAGE_VIOLATION", null, null)
                        def from = (side == "B") ? by_name : _name
                        throw new LineageViolation(
                            "stream [${from}] delivered [${_value}] with "
                            + "${_renderLineage(_index)}, but [${by_name}] is a declared "
                            + "descendant of [${_name}], so every item of both must carry "
                            + "[${_name}]. Grouping it would drop it, and a dropped item "
                            + "silently truncates the DAG."
                        )
                    }
                    if (side == "B") {
                        def b = [key: _index[by], hashes: new ArrayList(hashes), done: false]
                        waiting.add(b)
                        hashes.each((h) -> waiting_on.computeIfAbsent(h, (x) -> []).add(b))
                        return release([b])
                    }
                    def item_hash = "$_value".md5()
                    def fresh = []
                    hashes.each((h) -> {
                        def ids = seen.computeIfAbsent(h, (x) -> new HashSet())
                        if (ids.contains(item_hash)) return
                        if (!ids.isEmpty()) {
                            throw new LineageViolation(
                                "stream [${_name}] delivered ${_value} as [${_name}] ${h}, "
                                + "but another item already holds that hash. A parent "
                                + "item's hash is its identity, so two distinct items "
                                + "cannot share one, and a member of [${by_name}] cannot "
                                + "tell which of them it descends from."
                            )
                        }
                        ids.add(item_hash)
                        fresh.add(h)
                    })
                    fresh.each((h) -> arrived.computeIfAbsent(h, (x) -> []).add(item))
                    return release(fresh.collectMany((h) -> waiting_on.getOrDefault(h, [])))
                })
            }

            if (relation == "DESCENDANT_OF_BY") {
                // DESCENDANT branch: S items carry the by-hashes they descend
                // from in idx[by_name]. Mirror of the PARENT branch with the
                // join key inverted, then combine(by:0) against by_stream's
                // own hash.
                //
                // Items are AGGREGATED per by-hash before the join, so the
                // branch emits one tuple per key carrying that key's whole
                // list. Emitting one tuple per (key, item) — as this branch
                // did between bbbb599 and the fix — multiplies through the
                // cartesian `inject` fold below and forces `_batch` to try to
                // reassemble the group afterwards, which is what shattered a
                // collecting transform's input into singletons.
                def _name = name
                def bags = new ReleaseBags(_name as String, by_name as String, this._wholeFor(_name as String, by_name as String))
                return _stream.concat(this.one_null)
                .flatMap((item) -> {
                    if (item == null) {
                        return bags.incomplete().collect((h, items) -> new Tuple2([h], items))
                    }
                    def (_index, _value) = item
                    def by_hashes = _index[by_name]
                    // An ABSENT key and an EMPTY list are the same defect and
                    // are treated the same way. The empty list is the more
                    // dangerous of the two: `by_hashes.each` below iterates
                    // zero times, so before this check the item vanished
                    // without even reaching the dispatch log -- which is why
                    // the run that hit it reported no violations logged while
                    // items were disappearing.
                    if (by_hashes == null || by_hashes.size() == 0) {
                        this._logDispatch(_name, "LINEAGE_VIOLATION", null, null)
                        throw new LineageViolation(
                            "stream [${_name}] is a declared descendant of "
                            + "[${by_name}], so every item must carry "
                            + "[${by_name}] in its index, but [${_value}] "
                            + "arrived with ${_renderLineage(_index)}. "
                            + "Grouping it would drop it, and a dropped item "
                            + "silently truncates the DAG. Fix the producer of "
                            + "[${_name}] so it propagates its input index."
                        )
                    }
                    def item_hash = "$_value".md5()
                    def stamp = this._releasePath(_name as String, by_name as String, _index)
                    def root_cases = (stamp == null) ? null : this._rootCases(_name as String, by_name as String, _index)
                    def ready = []
                    by_hashes.each((h) -> {
                        if (bags.add(h, item, item_hash, stamp, root_cases)) {
                            ready.add(new Tuple2([h], bags.bag(h)))
                        }
                    })
                    return ready
                })
                .combine(by_stream.map((item) -> {
                    def (_index, _value) = item
                    def by_h = _index[by_name]
                    if (by_h == null || by_h.size() != 1) {
                        return new Tuple2([], _index[by])
                    }
                    return new Tuple2([by_h[0]], _index[by])
                }), by: 0)
                .map((combined) -> {
                    def (_, items, key) = combined
                    return [new Tuple3(key, _name, items)]
                })
            }

            if (relation == "SIBLING") {
                // SIBLING branch: S and the by-stream share an ancestor, and a
                // by-item takes every S item sharing one of its ancestor
                // hashes. Both sides go through ONE operator so each by-item
                // is matched once, over the union of its ancestors' bags. A
                // coassembly carries every sample's reads hash; joining it
                // once per hash, as a combine(by:0) on the ancestor hash did,
                // made one partial member per sample under one key.
                //
                // A by-item leaves once every one of its ancestor hashes is
                // complete by the sibling stamps, otherwise at close. The key
                // it leaves under is its own hash, which the fold below
                // matches against by_parsed.
                //
                // A bucket can hold items of other samples: under a shared
                // reference every item lands in one bucket. The member keeps
                // only the items agreeing with the by-item on every nearest
                // shared ancestor, which is what makes the bucket choice free.
                def anc_key = this._siblingJoinKey(name as String, by_name as String)
                def agree_keys = this._nearestSharedAncestors(name as String, by_name as String)
                def _name = name
                def bags = new ReleaseBags(_name as String, anc_key, this._wholeFor(_name as String, anc_key))
                def waiting = []
                def waiting_on = [:]
                def member = (Map b) -> {
                    def union = [:]
                    b.hashes.each((h) -> bags.bag(h).each((x) -> {
                        if (_agreesOn(agree_keys, x[0], b.index)) union.putIfAbsent("${x[-1]}".md5(), x)
                    }))
                    return new ArrayList(union.values())
                }
                def release = (List candidates) -> {
                    def out = []
                    candidates.each((b) -> {
                        if (b.done || !b.hashes.every((h) -> bags.isComplete(h))) return
                        b.done = true
                        def items = member(b)
                        if (items.size() > 0) out.add([new Tuple3(b.key, _name, items)])
                    })
                    return out
                }
                return _stream.map((x) -> ["S", x])
                .mix(by_stream.map((x) -> ["B", x]))
                .concat(this.one_null)
                .flatMap((msg) -> {
                    if (msg == null) {
                        return waiting
                        .findAll((b) -> !b.done)
                        .collect((b) -> new Tuple2(b, member(b)))
                        .findAll((bm) -> bm[1].size() > 0)
                        .collect((bm) -> [new Tuple3(bm[0].key, _name, bm[1])])
                    }
                    def (side, item) = msg
                    def (_index, _value) = item
                    def anc_hashes = _index[anc_key]
                    if (side == "B") {
                        if (anc_hashes == null || anc_hashes.size() == 0) return []
                        def b = [key: _index[by], index: _index, hashes: new ArrayList(anc_hashes), done: false]
                        waiting.add(b)
                        anc_hashes.each((h) -> waiting_on.computeIfAbsent(h, (x) -> []).add(b))
                        return release([b])
                    }
                    // Logged, not thrown, unlike DESCENDANT_OF_BY above: an
                    // item can relate to the by-stream through a shared
                    // ancestor other than the one keyed on here. The
                    // drop is still worth seeing, because a stream that drops
                    // every item is the same truncated DAG wearing a weaker
                    // relation.
                    if (anc_hashes == null || anc_hashes.size() == 0) {
                        this._logDispatch(_name, "LINEAGE_VIOLATION", null, null)
                        return []
                    }
                    def item_hash = "$_value".md5()
                    def stamp = this._releasePath(_name as String, anc_key, _index)
                    def root_cases = (stamp == null) ? null : this._rootCases(_name as String, anc_key, _index)
                    def completed = anc_hashes.findAll((h) -> bags.add(h, item, item_hash, stamp, root_cases))
                    return release(completed.collectMany((h) -> waiting_on.getOrDefault(h, [])))
                })
            }

            // WILDCARD (relation == "WILDCARD"): no lineage relationship
            // between this stream and the by-stream. Cartesian fan-out is
            // semantically correct here — every by-item is paired with
            // every S-item — so we must wait for the upstream to close.
            // Bag-insertion dedup guards against retry/replay duplication.
            def pending_groups = [:]
            def seen_per_group = [:]
            return _stream.concat(this.one_null)
            .flatMap((item) -> {
                if (item==null) {
                    return pending_groups
                    .collect((key, value) -> {
                        return new Tuple3(key, name, value)
                    })
                } else {
                    def (index, value) = item
                    def group_k = index[by_name]
                    def item_hash = "$value".md5()
                    def seen_for_group = seen_per_group.get(group_k, new HashSet())
                    if (seen_for_group.contains(item_hash)) {
                        return []
                    }
                    seen_for_group.add(item_hash)
                    seen_per_group[group_k] = seen_for_group
                    def group = pending_groups.get(group_k, [])
                    group.add(new Tuple2(index, value))
                    pending_groups[group_k] = group
                    return []
                }
            })
            .map(x -> [x])
        })
        .inject(by_parsed, (result, channel) -> { // reduce (to channel)
            // cant use ${combine(by: 0)} since when k not in index,
            // it should be treated as wildcard, not a specific value
            // x = Channel.fromList([[['a', 1]], [['a', 2]]])
            // y = Channel.fromList([[['b', 3]], [['b', 4]]])
            // x.combine(y).view()
            // [['a', 1], ['b', 3]]
            // [['a', 1], ['b', 4]]
            // [['a', 2], ['b', 3]]
            // [['a', 2], ['b', 4]]
            return result
            .combine(channel)
            .filter((_result) -> {
                def keys = _result
                .collect(x -> x[0])
                .findAll(x -> x!=null)
                if (keys.size()==0) return true
                // use intersection instead of equality to handle aggregate-then-distribute patterns
                // where a merged item carries all sample hashes but each individual item carries only its own
                def common = keys.inject(keys[0] as Set, (acc, k) -> acc.intersect(k as Set))
                return common.size() > 0
            })
        })
        // .view(v -> by_name=='b'? "^ $v" : null)
        .flatMap((_result) -> { // we are a channel now
            // each channel is [key, name, group]
            _result = _result.sort((a, b) -> { // back to original order
                return original_order[a[1]] <=> original_order[b[1]]
            })
            return this._caseMembers(_result, by_name as String, lanes).collect((member) -> {
                def (parts, tag) = member
                def groups = parts.collect(channel -> channel[-1])
                // Per-item indexes, kept UN-flattened. combineIndexes unions and
                // uniques these into one map, which is the right answer for the
                // task's own lineage and destroys the only record of which item
                // came from where. Built from the same `groups` in the same
                // closure as `values` below, so PROV[s][i] describes values[s][i]
                // by construction rather than by an ordering to maintain.
                // Defensive copy: these maps are the ones _post handed out and are
                // also held by index_history, and the task serialises them -- the
                // shared-collection race the .view/formatMap trap is made of.
                // stripReserved makes the copy and drops the sibling stamp, which
                // the cache member key reads PROV for and must never see.
                def per_item = groups.collect(channel -> channel.collect(group -> stripReserved(group[0])))
                def common_index = this.combineIndexes(per_item.flatten())
                def values = groups.collect(channel -> channel.collect(group -> group[-1]))
                common_index[PROV_KEY] = per_item
                def by_chain = parts.find((xx) -> xx[1] == by_name)?.getAt(2)?.getAt(0)?.getAt(0)?.get(SIBS_KEY)
                if (by_chain instanceof List) common_index[SIBS_KEY] = by_chain
                if (tag != null) common_index[CASES_KEY] = tag
                return [common_index, *values]
            })
        })
    }

    // The members one by-item makes, each as [parts, cases]. A single-case
    // run makes one, untagged. Otherwise a slot keeps the items that serve a
    // case of the by-item, and a member serves the cases every slot still
    // serves. A lane slot is one each case reads from its own producer, so it
    // is read per case: cases that see the same lane items share a member,
    // and a by-item two cases share never pools both lanes into one task.
    // Every other slot pools what the by-item's cases bring, which is how one
    // study-wide step serves several cases at once.
    private List _caseMembers(List parts, String by_name, List lanes) {
        if (this.all_cases.isEmpty()) return [[parts, null]]
        def by_cases = this._casesOf(parts.find((xx) -> xx[1] == by_name)[2][0][0] as Map)
        def serving = (List items, List cs) -> items.findAll((x) -> this._casesOf(x[0] as Map).any((c) -> c in cs))
        def kept = parts.collect((xx) -> xx[1] == by_name ? xx : [xx[0], xx[1], serving(xx[2], by_cases)])
        def views = [:]
        by_cases.each((c) -> {
            def view = kept.collect((xx) -> (xx[1] in lanes) ? [xx[0], xx[1], serving(xx[2], [c])] : xx)
            def seen = view.collect((xx) -> xx[2].collect((x) -> "${x[-1]}".md5()).sort())
            views.computeIfAbsent(seen, (k) -> [view, []])[1].add(c)
        })
        return views.values()
            .findAll((vc) -> vc[0].every((xx) -> !xx[2].isEmpty()))
            .collect((vc) -> {
                def (view, cs) = vc
                return [view, cs.findAll((c) -> view.every((xx) -> !serving(xx[2], [c]).isEmpty()))]
            })
            .findAll((vc) -> !vc[1].isEmpty())
    }

    public def group(by, streams, targets, batch_size) {
        return this._batch(batch_size, this._grouped(by, streams, targets))
    }

    // The cached form. `cache` names the step for the key helper:
    //   tk, sig      the transform key and signature the key folds
    //   slk          the channel name of each required slot, in slot order
    //   cache_root   where the shards are, in this process's coordinates
    //   cacheable    false sends every member to the real process
    //   helper       the command that runs metasmith.caching.invocation
    //   hits_log     the file one JSON line per hit member is appended to
    //   step, step_name
    // Returns [misses, hits]: two batched channels in the shape _batch
    // emits. A miss batch feeds the real process; a hit batch feeds its
    // `_cached` twin as [indexes, sources], where each source is
    // [position, shard file, name without its position].
    // `lanes` names the slots _caseMembers reads per case.
    public def group(by, streams, targets, batch_size, Map cache, List lanes = []) {
        return this._route(batch_size, this._grouped(by, streams, targets, lanes), cache)
    }

    // One helper call per batch decides every member of it. The Python side
    // is the only key implementation; this side only carries its verdict.
    // A member whose row is missing, a helper that fails, or a non-zero exit
    // is a miss: the cost of a wrong miss is compute, the cost of a wrong hit
    // is a wrong result.
    // Each helper is a python process plus two reader threads, and a probe pass
    // decides every step at once: unbounded, that is hundreds of processes against
    // a login node's per-user pid limit (512 on fir), and the probe died of it.
    private static final java.util.concurrent.Semaphore HELPER_SLOTS = new java.util.concurrent.Semaphore(8)

    public static String runHelper(helper, Map spec) {
        HELPER_SLOTS.acquire()
        try {
            def proc = new ProcessBuilder(helper as List<String>).start()
            proc.outputStream.withWriter("UTF-8") { w -> w << JsonOutput.toJson(spec) }
            def out = new StringBuilder()
            def err = new StringBuilder()
            proc.waitForProcessOutput(out, err)
            if (proc.exitValue() != 0) {
                throw new RuntimeException("cache helper failed (${proc.exitValue()}): ${err}")
            }
            return out.toString()
        } finally {
            HELPER_SLOTS.release()
        }
    }

    public static List probeMembers(helper, Map spec) {
        def rows = runHelper(helper, spec).split("\n").findAll(l -> l.trim().size() > 0).collect(l -> {
            def parts = l.trim().split(/\|/, 4) as List
            while (parts.size() < 4) parts << ""
            return parts
        })
        if (rows.size() != spec.members.size()) {
            throw new RuntimeException("cache helper answered ${rows.size()} rows for ${spec.members.size()} members")
        }
        return rows
    }

    // A member goes to one of three places: `miss`, the real process; `twin`,
    // the `_cached` twin, which places a shard's files and touches the absent
    // ones of a skipped ghost; `synth`, no process at all, its outputs named
    // off the manifest (`_synthOuts`). A probe pass sends every member to synth.
    private def _decide(batch, cache) {
        def members = batch.collect(item -> item[0])
        def rows = null
        if (cache.cacheable == true) {
            try {
                rows = probeMembers(cache.helper, [
                    tk: cache.tk, sig: cache.sig, slk: cache.slk,
                    cache_root: cache.cache_root, members: members,
                    mode: this.probing ? 'probe' : 'run', skip: this.footprint_cfg.skip,
                    run: this.footprint_cfg.run ?: '', keep: cache.keep == true,
                ])
            } catch (Exception e) {
                System.err.println("[metasmith] step ${cache.step} (${cache.step_name}): ${e.message}; running every member")
                rows = null
            }
        }
        return [batch, (0..<batch.size())].transpose().collect((item, i) -> {
            def index = [:] + item[0]
            def row = (rows == null) ? ["-", "-", "", ""] : rows[i]
            def verdict = row[1]
            index[KEY_KEY] = row[0]
            if (verdict == "stale") {
                throw new IllegalStateException(
                    "step ${cache.step} (${cache.step_name}): member ${row[0]} must run but reads a "
                    + "product this run skipped, so the probe pass and this pass disagree about the "
                    + "cache. Run again: the next probe sees the cache as it is now."
                )
            }
            def files = (row[3] ?: "").split(",").findAll(f -> f.size() > 1).collect(f -> [f.substring(1), f[0] == "+"])
            def route = "miss"
            if (this.probing) {
                route = "synth"
                if (files.isEmpty()) files = this._standIns(cache.outs, index)
                this._logProbe(cache, row[0], verdict, index)
            } else if (verdict == "hit" || verdict == "skip") {
                route = (verdict == "skip" && files.every(f -> !f[1])) ? "synth" : "twin"
                this._logHit(cache, row[0], row[2], index, verdict == "skip")
            } else {
                this._reading(index, cache.slk)
            }
            return [item: [index, *item[1..-1]], route: route, shard: row[2], files: files]
        })
    }

    // One output per slot for a member whose outputs nothing records. The
    // token is not a member key's tail, so no shard ever consumed its id, and
    // every member reading it is a miss.
    private List _standIns(List outs, Map index) {
        def key = index[KEY_KEY] as String
        def token = (key && key != "-") ? key.substring(key.length() - 16) : JsonOutput.toJson(stripReserved(index).sort()).md5().substring(0, 16)
        return outs.collect(o -> ["1-1-${o[0]}.u${token}${o[1]}" as String, false])
    }

    // The probe pass's form of a step with no inputs, which has no member to
    // answer for: one stand-in per output.
    public List unknowns(step, List outs) {
        def token = "${step}".md5().substring(0, 16)
        return outs.collect(o -> this.one_null.map(x -> [[:], Paths.get("/", ABSENT_DIR, "-", "1-1-${o[0]}.u${token}${o[1]}" as String)]))
    }

    private synchronized void _logProbe(cache, key, verdict, index) {
        def f = new File(this.footprint_cfg.probe_log as String)
        f.parentFile?.mkdirs()
        def line = [
            step: cache.step, key: key, verdict: verdict,
            entry: index.findAll((k, v) -> k != FILES_KEY && k != SIBS_KEY && k != CASES_KEY),
        ]
        f << JsonOutput.toJson(line) << "\n"
    }

    private synchronized void _logHit(cache, key, shard, index, boolean skipped) {
        if (cache.hits_log == null) return
        def f = new File(cache.hits_log as String)
        f.parentFile?.mkdirs()
        def line = [
            step: cache.step, step_name: cache.step_name, key: key, shard: shard,
            entry: index.findAll((k, v) -> k != FILES_KEY && k != SIBS_KEY && k != CASES_KEY),
        ]
        if (skipped) line.skipped = true
        if (index[CASES_KEY] instanceof List) line.cases = index[CASES_KEY]
        f << JsonOutput.toJson(line) << "\n"
    }

    // Each source is [position, shard file, name without its position]; an
    // empty shard file is one a run deleted, which the twin touches.
    private def _collateHits(rows) {
        def collated = this._collateBatch(rows.collect(r -> r.item))
        def indexes = collated[0]
        def sources = []
        rows.eachWithIndex { r, i ->
            r.files.sort { a, b -> a[0] <=> b[0] }.each { f ->
                def path = f[1] ? new File(new File(r.shard as String, "out"), f[0] as String).absolutePath : ""
                sources << [i + 1, path, (f[0] as String).replaceFirst(/^\d+-/, "")]
            }
        }
        return [indexes, sources]
    }

    // A batch of synth members in the shape a process emits, one channel per
    // output slot: `outs` holds each slot's [branch, "-<dtype><ext>"], the glob
    // codegen declares for it.
    private List _synthOuts(decided, List outs) {
        def batches = decided.map(rows -> rows.findAll(r -> r.route == "synth")).filter(rows -> rows.size() > 0)
        return outs.collect(o -> {
            def matcher = FileSystems.getDefault().getPathMatcher("glob:*-${o[0]}.*${o[1]}")
            return batches.map(rows -> {
                def indexes = this._collateBatch(rows.collect(r -> r.item))[0]
                def files = []
                rows.eachWithIndex { r, j ->
                    r.files.each { f ->
                        def name = "${j + 1}-" + (f[0] as String).replaceFirst(/^\d+-/, "")
                        if (matcher.matches(Paths.get(name))) files << Paths.get("/", ABSENT_DIR, r.item[0][KEY_KEY] as String, name)
                    }
                }
                return [indexes, files]
            }).filter(t -> !t[1].isEmpty())
        })
    }

    public def _route(size, channel, cache) {
        def decided = channel.collate(size).map(batch -> this._decide(batch, cache))
        if (this.deleting) decided.subscribe(onComplete: { this._closed(cache.step) })
        def misses = decided
            .map(rows -> rows.findAll(r -> r.route == "miss"))
            .filter(rows -> rows.size() > 0)
            .map(rows -> this._collateBatch(rows.collect(r -> r.item)))
        def hits = decided
            .map(rows -> rows.findAll(r -> r.route == "twin"))
            .filter(rows -> rows.size() > 0)
            .map(rows -> this._collateHits(rows))
        return [misses, hits, this._synthOuts(decided, cache.outs ?: [])]
    }

    // The outputs of a process, of its `_cached` twin and of its synth
    // members, one mixed channel per output slot, so downstream sees one producer.
    public List mixOuts(a, b, List c = null) {
        def outs = [a, b].transpose().collect((x, y) -> x.mix(y))
        return (c == null || c.isEmpty()) ? outs : [outs, c].transpose().collect((x, y) -> x.mix(y))
    }

    // The member a delivered output belongs to, the same at dispatch and at
    // delivery: its key, or its lineage when it has none.
    private static String _memberId(Map index) {
        def key = index[KEY_KEY] as String
        return (key && key != "-") ? key : "u" + JsonOutput.toJson(stripReserved(index).sort()).md5()
    }

    private void _reading(Map index, List slk) {
        if (!this.deleting) return
        def prov = index[PROV_KEY]
        if (!(prov instanceof List)) return
        def ids = new HashSet()
        prov.eachWithIndex { items, s ->
            items.each { it -> if (it[slk[s]] instanceof List) ids.addAll(it[slk[s]]) }
        }
        this.inflight[_memberId(index)] = ids
        ids.each { id -> this.pending_reads.merge(id, 1, (a, b) -> a + b) }
    }

    private void _delivered(Map index) {
        def ids = this.inflight.remove(_memberId(index))
        if (ids == null) return
        ids.each { id ->
            this.pending_reads.merge(id, -1, (a, b) -> a + b)
            this._maybeDelete(id as String)
        }
    }

    private void _produced(String id, item, String stream, producer, String cname) {
        if (!this.deleting || this.keep_streams.contains(stream)) return
        this.products[id] = [path: item, stream: stream, key: producer, cname: cname, gone: false]
        this.products_of.computeIfAbsent(stream, x -> Collections.synchronizedList(new ArrayList())).add(id)
        this._maybeDelete(id)
    }

    private void _closed(step) {
        this.closed_steps.add(step as Integer)
        this.readers_of.each { stream, steps ->
            if (!(steps as List).contains(step as Integer)) return
            new ArrayList(this.products_of.getOrDefault(stream, [])).each { id -> this._maybeDelete(id as String) }
        }
    }

    // A failed reader never delivers, so its inputs stay for the rerun.
    private void _maybeDelete(String id) {
        def p = null
        synchronized (this.products) {
            p = this.products.get(id)
            if (p == null || p.gone) return
            if ((this.pending_reads.get(id) ?: 0) > 0) return
            if (!(this.readers_of.get(p.stream) ?: []).every(s -> this.closed_steps.contains(s as Integer))) return
            p.gone = true
        }
        this._remove(id, p)
    }

    // The work dir is this run's own. The shard is shared with every run on
    // the agent home, so its file goes through the helper, which leaves it to
    // any other live run that leased the key (`caching.leases`).
    private void _remove(String id, Map p) {
        if (p.path instanceof Path) _rmTree(p.path as Path)
        def key = p.key as String
        def shard = "-"
        if (key && key != "-" && this.footprint_cfg.cache_root) {
            try {
                shard = runHelper(this.footprint_cfg.helper, [
                    op: "delete", cache_root: this.footprint_cfg.cache_root,
                    run: this.footprint_cfg.run ?: '', items: [[key, p.cname]],
                ]).trim()
            } catch (Exception e) {
                System.err.println("[metasmith] kept [${p.cname}] in the cache: ${e.message}")
                shard = "error"
            }
        }
        this._logDeleted([stream: p.stream, id: id, key: key, path: "${p.path}" as String, shard: shard])
    }

    // Renamed away first, so a driver killed mid-delete leaves the product
    // absent rather than half there: a half-deleted shard directory would
    // still probe as a hit. Never follows a link, so a product that links
    // into a reference does not take the reference with it.
    private static boolean _rmTree(Path path) {
        if (!Files.exists(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) return false
        def gone = path.resolveSibling(".msm-gone.${path.fileName}.${System.nanoTime()}" as String)
        Files.move(path, gone, java.nio.file.StandardCopyOption.ATOMIC_MOVE)
        def walk = Files.walk(gone)
        try {
            walk.sorted(Comparator.reverseOrder()).forEach(x -> Files.deleteIfExists(x))
        } finally {
            walk.close()
        }
        return true
    }

    private synchronized void _logDeleted(Map line) {
        if (this.footprint_cfg.deleted_log == null) return
        def f = new File(this.footprint_cfg.deleted_log as String)
        f.parentFile?.mkdirs()
        f << JsonOutput.toJson(line) << "\n"
    }

    private def _collateBatch(batch) {
        def streams = batch.collect(item -> {
            def index = [:]+item[0] // copy to avoid mutating shared state
            def values = item[1..-1]
            index[FILES_KEY] = values.collect(group -> group*.toString())
            return [index, *values]
        }).transpose()
        def indexes = streams[0]
        // careful, this unique() could remove real file collisions as well!
        // this is needed for cases where reference dbs are passed multiple times per batch
        def values = streams[1..-1].collect(stream -> stream.flatten().unique())
        return [indexes, *values]
    }

    // `size` is the GROUP-COUNT axis, never the within-group member count:
    // every branch of group() emits one result per by-key holding that key's
    // whole list, so collating `size` of them folds `size` whole groups into
    // one task. This is what `batch_size` means everywhere else in the system
    // — `plan_oracle` predicts `ceil(len(group_by_instances) / batch_size)`
    // tasks, `cache_decisions` and `virtual_runtime` both chunk
    // `group_by_instances` by it, and `checkm`/`gtdbtk` pair `group_by=asm`
    // with `batch_size=25`/`100` while iterating `context.AsBatch()`.
    public def _batch(size, channel) {
        return channel.collate(size).map(batch -> this._collateBatch(batch))
    }

    public def _debatch(streams) {
        // streams is a list of each of the channels produced:
        // output:
        //      tuple val(index),path("*i") <- stream 1
        //      tuple val(index),path("*j") <- stream 2
        // * this is identical to _post()
        return streams.collect(stream -> {
            return stream.flatMap((indexes, bag) -> {
                // since process was batched, bag is a mix of groups and batches
                // while index is a list of indexes
                def is_batched = indexes instanceof List
                indexes = is_batched ? indexes : [indexes]
                if (this.deleting) indexes.each(index -> this._delivered(index as Map))
                indexes = indexes.collect(index -> Orchestrator.stripReserved(index) + index.subMap([SIBS_KEY, CASES_KEY, KEY_KEY]).findAll((k, v) -> v != null))
                bag = (bag instanceof List)? bag : [bag]
                if (!is_batched) {
                    // Non-batched: return the single item directly without numeric-prefix parsing
                    return [new Tuple2(indexes[0], bag.size() == 1 ? bag[0] : bag)]
                }
                def batches = bag.groupBy(path -> {
                    return (path.name.split('-', 2)[0] as Integer) - 1
                })
                // Groovy reads a negative index from the end, so an unchecked
                // `0-` prefix would hand one member's files to another.
                batches.each((i, group) -> {
                    if (i < 0 || i >= indexes.size()) {
                        throw new IllegalStateException(
                            "batched output ${group.collect(p -> p.name)} names "
                            + "member ${i + 1} of a batch of ${indexes.size()}"
                        )
                    }
                })
                return batches.collect((i, group) -> {
                    return new Tuple2(indexes[i], group)
                })
            })
        })
    }

    // The mixed stream carries the first stream's name. Release still counts
    // every producer, because each item's chain names the post that made it.
    public def mix(streams) {
        def (name, _) = streams[0]
        this._assertUnsealed("mix into [${name}]")
        return new Tuple2(
            name,
            streams
            .collect((_name, _stream) -> _stream)
            .inject((result, _stream) -> {
                return result.mix(_stream)
            })
        )
    }

    // The items of `stream` that serve one of `wanted`, each tagged with only
    // those cases: a step that serves some cases reads every input through
    // this, so its members and products serve no other case. The group() it
    // feeds records `wanted` as the cases its posts serve.
    public def cases(stream, List wanted) {
        def (name, _stream) = stream
        this._assertUnsealed("cases of [${name}]")
        this.served_now = wanted
        return new Tuple2(name, _stream.flatMap((index, item) -> {
            def tag = this._casesOf(index as Map).findAll((c) -> c in wanted)
            if (tag.isEmpty()) return []
            def out = [:] + index
            out[CASES_KEY] = tag
            return [[out, item]]
        }))
    }

    // public def unify(streams) {
    //     return streams
    //     .collect((stream) -> { // map
    //         def (name, _stream) = stream
    //         return _stream.collect(flat: false).map(x -> [x])
    //         // .view(v -> "  .${v}")

    //     })
    //     .inject((result, channel) -> { // reduce (to channel)
    //         return result
    //         .combine(channel)
    //         // .view(v -> "  .${v}")
    //     })
    //     .map((_result) -> {
    //         def indexes = _result.collect(channel -> channel.collect(item -> item[0])).flatten()
    //         def values = _result.collect(channel -> channel.collect(item -> item[-1]))
    //         return [this.combineIndexes(indexes), *values]
    //     })
    // }

    // public def xross(streams) {
    //     return streams
    //     .collect((stream) -> { // map
    //         def (name, _stream) = stream
    //         return _stream
    //         .map(item -> [item])

    //     })
    //     .inject((result, channel) -> { // reduce (to channel)
    //         return result
    //         .combine(channel)
    //     })
    //     .map((_result) -> {
    //         def indexes = _result.collect(item -> item[0])
    //         def values = _result.collect(item -> [item[-1]])
    //         return [combineIndexes(indexes), *values]
    //     })
    // }

    // Every item of `stream`, held until `signal` has emitted all it will. A step reads
    // its env through this when the env has a pull, so none starts before the image is pulled,
    // and the wait touches no index, so no cache key sees it. A signal that emits nothing
    // holds the stream forever, which is why a failed pull stops the run (codegen).
    public def after(stream, signal) {
        def (name, _stream) = stream
        def (_name, _signal) = signal
        this._assertUnsealed("hold [${name}]")
        def done = _signal.collect().map((x) -> true)
        return new Tuple2(name, _stream.map((x) -> [x]).combine(done).map((x) -> x[0]))
    }

    public static String JsonforEcho(map) {
        return JsonOutput.toJson(map).replace(/"/,"\\\"")    
    }

    // `wanted` limits a target stream to the items of the cases that asked for
    // it, when another case also posts into that stream.
    public def publish(stream, List wanted = null) {
        def (name, _stream) = stream
        def kept = this.probing ? _stream.filter(x -> false)
            : (wanted == null) ? _stream : _stream.filter((index, item) -> this._casesOf(index as Map).any((c) -> c in wanted))
        return kept.map((index, item) -> item)
    }
}
