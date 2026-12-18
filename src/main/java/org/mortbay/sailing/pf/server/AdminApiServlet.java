package org.mortbay.sailing.pf.server;

import java.io.IOException;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.client.HttpClient;
import org.mortbay.sailing.pf.analysis.BoatDerived;
import org.mortbay.sailing.pf.analysis.ConversionGraph;
import org.mortbay.sailing.pf.analysis.BoatPf;
import org.mortbay.sailing.pf.analysis.DesignDerived;
import org.mortbay.sailing.pf.analysis.DesignProfile;
import org.mortbay.sailing.pf.analysis.DesignProfileBuilder;
import org.mortbay.sailing.pf.analysis.DivisionPf;
import org.mortbay.sailing.pf.analysis.DuplicateRaces;
import org.mortbay.sailing.pf.analysis.EntryResidual;
import org.mortbay.sailing.pf.analysis.PerformanceProfile;
import org.mortbay.sailing.pf.analysis.PfQuality;
import org.mortbay.sailing.pf.analysis.ReferenceFactors;
import org.mortbay.sailing.pf.analysis.ReferenceNetworkBuilder;
import org.mortbay.sailing.pf.data.Boat;
import org.mortbay.sailing.pf.data.BoatAlias;
import org.mortbay.sailing.pf.data.Certificate;
import org.mortbay.sailing.pf.data.Club;
import org.mortbay.sailing.pf.data.Design;
import org.mortbay.sailing.pf.data.Division;
import org.mortbay.sailing.pf.data.EntryVariant;
import org.mortbay.sailing.pf.data.Factor;
import org.mortbay.sailing.pf.data.Finisher;
import org.mortbay.sailing.pf.data.Identity;
import org.mortbay.sailing.pf.data.Link;
import org.mortbay.sailing.pf.data.Race;
import org.mortbay.sailing.pf.data.SailSysEvent;
import org.mortbay.sailing.pf.data.SeriesType;
import org.mortbay.sailing.pf.data.Series;
import org.mortbay.sailing.pf.data.TopYachtGroup;
import org.mortbay.sailing.pf.importer.IdGenerator;
import org.mortbay.sailing.pf.importer.SailSysImporter;
import org.mortbay.sailing.pf.importer.TopYachtPrefix;
import org.mortbay.sailing.pf.store.DataStore;

public class AdminApiServlet extends HttpServlet
{
    private static final JsonMapper MAPPER = JsonMapper.builder()
        .addModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .build();
    private static final JsonMapper MAPPER_FULL = JsonMapper.builder()
        .addModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(MapperFeature.USE_ANNOTATIONS)
        .build();
    private static final int DEFAULT_PAGE_SIZE = 50;

    private final DataStore store;
    private final TaskService _taskService;
    private final AnalysisCache cache;
    private final HttpClient httpClient;
    private final AuthConfig authConfig;

    public AdminApiServlet(DataStore store, TaskService taskService, AnalysisCache cache,
                           HttpClient httpClient, AuthConfig authConfig)
    {
        this.store = store;
        this._taskService = taskService;
        this.cache = cache;
        this.httpClient = httpClient;
        this.authConfig = authConfig;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String path = req.getPathInfo();
        if (path == null)
            path = "/";

        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");

        if ("/stats".equals(path))
            handleStats(resp);
        else if ("/health".equals(path))
            handleHealth(resp);
        else if ("/settings".equals(path))
            writeJson(resp, _taskService != null
                ? Map.of("targetIrcYear", _taskService.targetIrcYear()) : Map.of());
        else if (path.matches("/boats/[^/]+/pf"))
            handleBoatPf(boatKey(path.replaceAll("^/boats/|/pf$", "")), resp);
        else if (path.matches("/boats/[^/]+/profile"))
            handleBoatProfile(boatKey(path.replaceAll("^/boats/|/profile$", "")), resp);
        else if (path.matches("/boats/[^/]+/reference"))
            handleBoatReference(boatKey(path.replaceAll("^/boats/|/reference$", "")), resp);
        else if (path.matches("/boats/[^/]+/identities"))
            handleBoatIdentities(path.replaceAll("^/boats/|/identities$", ""), resp);
        else if ("/boats/merge-plan".equals(path))
            handleBoatMergePlan(req, resp);
        else if (path.startsWith("/boats"))
            handleBoats(path.substring("/boats".length()), req, resp);
        else if (path.matches("/designs/[^/]+/profile"))
            handleDesignProfile(path.replaceAll("^/designs/|/profile$", ""), resp);
        else if (path.startsWith("/designs"))
            handleDesigns(path.substring("/designs".length()), req, resp);
        else if (path.matches("/clubs/import/[^/]+/log"))
            handleClubImportLog(path.replaceAll("^/clubs/import/|/log$", ""), req, resp);
        else if (path.startsWith("/clubs/import/"))
            handleClubImportStatus(path.substring("/clubs/import/".length()), resp);
        else if (path.startsWith("/clubs"))
            handleClubs(path.substring("/clubs".length()), req, resp);
        else if (path.startsWith("/races"))
            handleRaces(path.substring("/races".length()), req, resp);
        else if ("/series/chart".equals(path))
            handleSeriesChart(req, resp);
        else if (path.startsWith("/series"))
            handleSeries(path.substring("/series".length()), req, resp);
        else if ("/pf/quality".equals(path))
            handlePfQuality(resp);
        else if ("/comparison/candidates".equals(path))
            handleComparisonCandidates(req, resp);
        else if ("/comparison/chart".equals(path))
            handleComparisonChart(req, resp);
        else if ("/comparison/division".equals(path))
            handleComparisonDivision(req, resp);
        else if ("/comparison/race-boats".equals(path))
            handleComparisonRaceBoats(req, resp);
        else if ("/comparison/elapsed-chart".equals(path))
            handleElapsedComparisonChart(req, resp);
        else if ("/design-comparison/candidates".equals(path))
            handleDesignComparisonCandidates(req, resp);
        else if ("/design-comparison/chart".equals(path))
            handleDesignComparisonChart(req, resp);
        else if ("/importers/status".equals(path))
            handleImporterStatus(resp);
        else if ("/importers".equals(path))
            handleImporters(resp);
        else if ("/user-requests/count".equals(path))
            handleUserRequestsCount(resp);
        else if ("/user-requests".equals(path))
            handleUserRequests(req, resp);
        else
            resp.sendError(404);
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String path = req.getPathInfo();
        if (path == null)
            path = "/";

        resp.setContentType("application/json");
        resp.setCharacterEncoding("UTF-8");

        if ("/boats/exclude".equals(path))
            handleSetExcluded("boats", req, resp);
        else if ("/designs/exclude".equals(path))
            handleSetExcluded("designs", req, resp);
        else if ("/clubs/exclude".equals(path))
            handleSetClubExcluded(req, resp);
        else if ("/races/exclude".equals(path))
            handleSetExcluded("races", req, resp);
        else if ("/series/exclude".equals(path))
            handleSetSeriesExcluded(req, resp);
        else if ("/designs/ignore".equals(path))
            handleSetDesignIgnored(req, resp);
        else if (path.startsWith("/importers/") && path.endsWith("/run"))
        {
            String name = path.substring("/importers/".length(), path.length() - "/run".length());
            String mode = req.getParameter("mode");
            if (mode == null)
                mode = "api";
            handleImporterRun(name, mode, req, resp);
        }
        else if ("/importers/stop".equals(path))
        {
            _taskService.requestStop();
            resp.setStatus(200);
            writeJson(resp, Map.of("ok", true));
        }
        else if ("/importers/run-schedule".equals(path))
        {
            if (_taskService.submitScheduledRun())
            {
                resp.setStatus(202);
                writeJson(resp, Map.of("accepted", true));
            }
            else
            {
                resp.setStatus(409);
                writeJson(resp, Map.of("error", "An import is already running or no tasks are scheduled"));
            }
        }
        else if ("/importers/run-startup".equals(path))
        {
            if (_taskService.runStartupTasks())
            {
                resp.setStatus(202);
                writeJson(resp, Map.of("accepted", true));
            }
            else
            {
                resp.setStatus(409);
                writeJson(resp, Map.of("error", "An import is already running or no tasks are flagged for on-start"));
            }
        }
        else if ("/schedule".equals(path))
        {
            handleSetSchedule(req, resp);
        }
        else if ("/boats/merge".equals(path))
        {
            handleMergeBoats(req, resp);
        }
        else if ("/designs/merge".equals(path))
        {
            handleMergeDesigns(req, resp);
        }
        else if ("/boats/edit".equals(path))
        {
            handleEditBoat(req, resp);
        }
        else if ("/boats/identities".equals(path))
            handleEditBoatIdentities(req, resp);
        else if ("/boats/unlink".equals(path))
            handleUnlinkIdentity(req, resp);
        else if ("/designs/edit".equals(path))
        {
            handleEditDesign(req, resp);
        }
        else if ("/clubs/edit".equals(path))
        {
            handleEditClub(req, resp);
        }
        else if ("/series/edit".equals(path))
        {
            handleEditSeries(req, resp);
        }
        else if ("/boats/resolve".equals(path))
        {
            handleResolveBoats(req, resp);
        }
        else if ("/clubs/import".equals(path))
        {
            handleClubImport(req, resp);
        }
        else if ("/boats/merge-request".equals(path) || "/designs/merge-request".equals(path)
            || "/boats/edit-request".equals(path) || "/designs/edit-request".equals(path)
            || "/clubs/edit-request".equals(path) || "/series/edit-request".equals(path)
            || "/boats/exclude-request".equals(path) || "/designs/exclude-request".equals(path)
            || "/clubs/exclude-request".equals(path) || "/races/exclude-request".equals(path)
            || "/series/exclude-request".equals(path)
            || "/designs/ignore-request".equals(path)
            || "/boats/dubious-request".equals(path) || "/designs/dubious-request".equals(path)
            || "/series/dubious-request".equals(path) || "/races/dubious-request".equals(path))
        {
            handleUserRequest(path, req, resp);
        }
        else if ("/user-requests/tick".equals(path))
        {
            handleUserRequestTick(req, resp);
        }
        else
        {
            resp.sendError(404);
        }
    }

    /**
     * POST /api/{boats|designs|races}/exclude — sets the excluded flag for one or more entities.
     * <p>
     * Reads a JSON body with either {@code id} (String, single) or {@code ids} (String array)
     * plus {@code excluded} (boolean). Each id is delegated to the matching store setter
     * ({@code setBoatExcluded}, {@code setDesignExcluded}, {@code setRaceExcluded}), which
     * persists the change to {@code exclusions.yaml}. Returns {@code {ok, excluded, count}}
     * on success; 400 if no ids were supplied or the entity is unrecognised, 500 on store error.
     */
    @SuppressWarnings("unchecked")
    private void handleSetExcluded(String entity, HttpServletRequest req,
                                   HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> ids = readIds(body, "id", "ids");
            if (ids.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "id or ids is required"));
                return;
            }
            boolean excluded = Boolean.TRUE.equals(body.get("excluded"));
            String reason = body.get("reason") instanceof String s ? s : null;
            for (String id : ids)
            {
                switch (entity)
                {
                    case "boats" -> store.setBoatExcluded(id, excluded, reason);
                    case "designs" -> store.setDesignExcluded(id, excluded);
                    case "races" -> store.setRaceExcluded(id, excluded, reason);
                    default        -> { resp.sendError(400); return; }
                }
            }
            writeJson(resp, Map.of("ok", true, "excluded", excluded, "count", ids.size()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/series/exclude — sets the excluded flag for one or more series, keyed by name.
     * Accepts either {@code name} (single) or {@code names} (array) plus {@code excluded}.
     */
    @SuppressWarnings("unchecked")
    private void handleSetSeriesExcluded(HttpServletRequest req,
                                       HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> names = readIds(body, "name", "names");
            if (names.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "name or names is required"));
                return;
            }
            boolean excluded = Boolean.TRUE.equals(body.get("excluded"));
            String reason = body.get("reason") instanceof String s ? s : null;
            for (String name : names)
            {
                store.setSeriesExcluded(name, excluded, reason);
            }
            writeJson(resp, Map.of("ok", true, "excluded", excluded, "count", names.size()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /** Read either {@code singleKey} (String) or {@code listKey} (List<String>) from the body. */
    @SuppressWarnings("unchecked")
    private static List<String> readIds(Map<String, Object> body, String singleKey, String listKey)
    {
        Object list = body.get(listKey);
        if (list instanceof List<?> l)
            return l.stream().filter(Objects::nonNull).map(Object::toString).toList();
        Object single = body.get(singleKey);
        if (single instanceof String s && !s.isBlank())
            return List.of(s);
        return List.of();
    }

    /**
     * GET /api/stats — returns aggregate entity counts for the dashboard header.
     * <p>
     * Merges the club seed with persisted club records to obtain the total club count,
     * then returns JSON with keys {@code races}, {@code boats}, {@code designs}, {@code clubs},
     * and {@code series} (non-catch-all, non-excluded series only). Each count has a matching
     * {@code …Excluded} key giving the number of entities of that type that are currently
     * excluded from analysis.
     */
    /**
     * GET /api/health — data-cleanliness health check.
     *
     * <p>Returns the residual stale-boat violations found by the startup repair passes
     * (see {@link org.mortbay.sailing.pf.store.DataStore#findStaleBoatViolations}).
     * An empty list means the dataset is clean; a non-empty list means something the
     * repair passes could not auto-fix and needs admin attention. Always responds 200
     * (machine-readable); also sets an {@code X-PF-Health: degraded} header when the
     * list is non-empty so a polling UI can surface a red badge.</p>
     *
     * <p>Response shape:
     * <pre>{
     *   "ok": true,
     *   "staleBoats": []
     * }</pre>
     * or when degraded:
     * <pre>{
     *   "ok": false,
     *   "staleBoats": ["alias-stale boat ...", "design-override drift on ...", ...]
     * }</pre>
     */
    private void handleHealth(HttpServletResponse resp) throws IOException
    {
        List<String> violations = store.findStaleBoatViolations();
        boolean ok = violations.isEmpty();
        if (!ok)
            resp.setHeader("X-PF-Health", "degraded");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ok", ok);
        body.put("staleBoats", violations);
        writeJson(resp, body);
    }

    private void handleStats(HttpServletResponse resp) throws IOException
    {
        // Merge seed + persisted to get total club count
        Map<String, Club> allClubs = new LinkedHashMap<>(store.clubSeed());
        allClubs.putAll(store.clubs());
        long excludedClubs = allClubs.keySet().stream()
            .filter(store::isClubExcluded)
            .count();
        // Series: count non-catch-all series, splitting by excluded vs not.
        long seriesCount = 0, excludedSeries = 0;
        for (Club c : store.clubs().values())
        {
            if (c.series() == null) continue;
            for (Series s : c.series())
            {
                if (s.isCatchAll()) continue;
                if (store.isSeriesExcluded(s.name())) excludedSeries++;
                else seriesCount++;
            }
        }
        long excludedBoats = store.boats().values().stream()
            .filter(b -> store.isBoatExcluded(b.id())
                      || (b.designId() != null && store.isDesignExcluded(b.designId())))
            .count();
        long excludedDesigns = store.designs().keySet().stream()
            .filter(store::isDesignExcluded)
            .count();
        long excludedRaces = store.races().keySet().stream()
            .filter(store::isRaceExcluded)
            .count();
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("boats",          store.boats().size()   - excludedBoats);
        stats.put("boatsExcluded",  excludedBoats);
        stats.put("designs",        store.designs().size() - excludedDesigns);
        stats.put("designsExcluded", excludedDesigns);
        stats.put("clubs",          allClubs.size() - excludedClubs);
        stats.put("clubsExcluded",  excludedClubs);
        stats.put("series",         seriesCount);
        stats.put("seriesExcluded", excludedSeries);
        stats.put("races",          store.races().size()   - excludedRaces);
        stats.put("racesExcluded",  excludedRaces);
        writeJson(resp, stats);
    }

    /**
     * GET /api/boats[/{id}] — boat listing or single-boat detail.
     * <p>
     * <b>List</b> (sub is empty or "/"): supports pagination ({@code page}, {@code size}),
     * free-text search ({@code q} matches id or name), optional filters by {@code designId} or
     * {@code clubId}, and sort by {@code sailNumber}, {@code name}, {@code designId},
     * {@code clubId}, {@code spinRef}, {@code pf}, {@code finishes}, {@code lastRaced} or {@code profile}.
     * The {@code dupeFilter} parameter restricts results to likely-duplicate boats. Values:
     * {@code sail} (boats sharing a sail number with ≥1 other boat — the legacy duplicate-sail
     * filter); {@code sailName} (boats matching another on sail # and normalised name but
     * differing on design); {@code sailDesign} (boats matching another on sail # and design
     * but with a different normalised name); {@code sailDesignName} (boats matching another
     * on sail # and design where one's normalised name is a substring of the other's, e.g.
     * "azzuro" inside "komatsuazzuro"); {@code rename} (likely renames: same sail # and design,
     * different normalised name, racing periods that do not overlap — see
     * {@link #renameCandidates}); {@code sameCert} (boats carrying the same certificate — see
     * {@link #sameCertificateCandidates}). Omit or send an empty value for no de-dup filter.
     * The {@code showExcluded} flag (default false) hides boats that are
     * individually excluded or whose design is excluded. The {@code excludeNulls} flag removes
     * rows where the sort column is null.
     * Each row includes the boat's spin RF, PF, finish count, performance profile score, and
     * excluded status from the analysis cache.
     * <p>
     * <b>Detail</b> (sub is "/{id}"): returns the raw {@link org.mortbay.sailing.pf.data.Boat}
     * record as JSON; 404 if not found.
     */
    private void handleBoats(String sub, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if (sub.isEmpty() || "/".equals(sub))
        {
            int page = parseIntParam(req, "page", 0);
            int size = parseIntParam(req, "size", DEFAULT_PAGE_SIZE);
            String q = req.getParameter("q");
            String sort = req.getParameter("sort");
            boolean asc = !"desc".equals(req.getParameter("dir"));
            String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;
            String dupeFilter = req.getParameter("dupeFilter");
            if (dupeFilter == null)
                dupeFilter = "";
            boolean hideEmpty = "true".equals(req.getParameter("hideEmpty"));

            // De-dup filter operates on the full dataset; text search is applied on top.
            // candidateIds == null means "no filter"; an empty set means "filter, but matched
            // nothing" — both paths use the same downstream filter() below.
            Set<String> candidateIds = computeDupeCandidates(dupeFilter);

            String filterDesignId = req.getParameter("designId");
            String filterClubId   = req.getParameter("clubId");
            boolean showExcluded = "true".equals(req.getParameter("showExcluded"));
            final Set<String> finalCandidateIds = candidateIds;
            List<Boat> all = store.boats().values().stream()
                .filter(b -> finalCandidateIds == null || finalCandidateIds.contains(b.id()))
                .filter(b -> filterDesignId == null || filterDesignId.equals(b.designId()))
                .filter(b -> filterClubId == null || b.hasClub(filterClubId))
                .filter(b -> showExcluded
                    || (!store.isBoatExcluded(b.id())
                        && (b.designId() == null || !store.isDesignExcluded(b.designId()))))
                .filter(b -> lower == null
                    || b.id().toLowerCase().contains(lower)
                    || b.name().toLowerCase().contains(lower)
                    || b.identities().values().stream().anyMatch(i -> i.name().toLowerCase().contains(lower)))
                .collect(Collectors.toList());

            // Each boat under its current identity, then a row for each of its other identities
            // (the names it raced under before or alongside), which opens the boat. Not in the
            // duplicate views: they are the same boat.
            List<BoatListEntry> entries = new ArrayList<>();
            // Every row's span gives its last race date; a boat of several identities also
            // counts each identity's finishes from it.
            Map<String, IdentitySpan> spans = identitySpans();
            for (Boat b : all)
            {
                if (lower == null || b.id().toLowerCase().contains(lower) || b.name().toLowerCase().contains(lower))
                    entries.add(new BoatListEntry(b, null, spans.get(b.id())));
                if (candidateIds == null)
                    for (String identityId : b.identities().keySet())
                        if (!identityId.equals(b.id()) && (lower == null
                            || b.identities().get(identityId).name().toLowerCase().contains(lower)
                            || identityId.toLowerCase().contains(lower)))
                            entries.add(new BoatListEntry(b, identityId, spans.get(identityId)));
            }

            if (sort != null && !sort.isBlank())
            {
                Comparator<Boat> cmp = switch (sort)
                {
                    case "sailNumber" -> Comparator.comparing(Boat::sailNumber, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "name"       -> Comparator.comparing(Boat::name,       Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "designId"   -> Comparator.comparing(Boat::designId,   Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "clubId" ->
                        Comparator.comparing(Boat::primaryClubId, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "spinRef"      -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.referenceFactors() != null && bd2.referenceFactors().spin() != null) ? bd2.referenceFactors().spin().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "nonSpinRef"   -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.referenceFactors() != null && bd2.referenceFactors().nonSpin() != null) ? bd2.referenceFactors().nonSpin().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "twoHandedRef" -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.referenceFactors() != null && bd2.referenceFactors().twoHanded() != null) ? bd2.referenceFactors().twoHanded().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "pf"          -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.pf() != null && bd2.pf().spin() != null) ? bd2.pf().spin().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "pfNonSpin"   -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.pf() != null && bd2.pf().nonSpin() != null) ? bd2.pf().nonSpin().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "pfTwoHanded" -> Comparator.comparing(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return (bd2 != null && bd2.pf() != null && bd2.pf().twoHanded() != null) ? bd2.pf().twoHanded().value() : 0.0; },
                                            Comparator.<Double>naturalOrder());
                    case "finishes"   -> Comparator.comparingInt(
                                            (Boat b2) -> { BoatDerived bd2 = cache.boatDerived().get(b2.id()); return bd2 != null ? bd2.raceIds().size() : 0; });
                    case "profile"    -> Comparator.comparingDouble(
                                            (Boat b2) -> { PerformanceProfile p2 = cache.profilesByBoatId().get(b2.id()); return p2 != null ? p2.overallScore() : 0.0; });
                    default           -> Comparator.comparing(Boat::id,         Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                };
                Comparator<BoatListEntry> ecmp = switch (sort)
                {
                    case "sailNumber" -> Comparator.comparing(BoatListEntry::sailNumber, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "name"       -> Comparator.comparing(BoatListEntry::name, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "clubId"     -> Comparator.comparing(BoatListEntry::primaryClubId, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "finishes"   -> Comparator.comparingInt(e -> e.finishes(cache.boatDerived().get(e.boat().id())));
                    case "lastRaced"  -> Comparator.comparing(BoatListEntry::lastRaced, Comparator.nullsFirst(Comparator.naturalOrder()));
                    default           -> Comparator.comparing(BoatListEntry::boat, cmp);
                };
                entries.sort(asc ? ecmp : ecmp.reversed());
            }

            List<Map<String, Object>> rows = entries.stream().map(e ->
            {
                Boat b = e.boat();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id",         b.id());
                row.put("sailNumber", e.sailNumber());
                row.put("name",       e.name());
                if (e.identityId() != null)
                {
                    // Another identity of boat b (a former name): its own row, opening b
                    row.put("aliasOf", b.name());
                    row.put("identityId", e.identityId());
                    LocalDate from = e.from();
                    LocalDate until = e.until();
                    if (from != null) row.put("aliasFrom", from.toString());
                    if (until != null) row.put("aliasUntil", until.toString());
                }
                row.put("designId",   b.designId());
                row.put("designExcluded", b.designId() != null && store.isDesignExcluded(b.designId()));
                row.put("designIgnored",  b.designId() != null && store.isDesignIgnored(b.designId()));
                row.put("designFlags", designFlags(b.designId(), b.id()));
                row.put("modified", store.isBoatModified(b.id()));
                // A boat of several identities: each row shows its identity's clubs and races
                List<String> clubIds = e.clubIds();
                row.put("clubId", e.primaryClubId());
                row.put("clubIds", clubIds);
                row.put("links", b.links());
                putClubNaming(row, e.primaryClubId());
                row.put("clubNames", clubNamings(clubIds));
                row.put("clubExcluded", !b.clubIds().isEmpty()
                    && b.clubIds().stream().allMatch(store::isClubExcluded));
                BoatDerived bd = cache.boatDerived().get(b.id());
                ReferenceFactors rf = (bd != null) ? bd.referenceFactors() : null;
                row.put("spinRef",      rf != null && rf.spin()      != null ? factorMap(rf.spin())      : null);
                row.put("nonSpinRef",   rf != null && rf.nonSpin()   != null ? factorMap(rf.nonSpin())   : null);
                row.put("twoHandedRef", rf != null && rf.twoHanded() != null ? factorMap(rf.twoHanded()) : null);
                BoatPf pf = (bd != null) ? bd.pf() : null;
                row.put("pf",          pf != null && pf.spin()      != null ? factorMap(pf.spin())      : null);
                row.put("pfNonSpin",   pf != null && pf.nonSpin()   != null ? factorMap(pf.nonSpin())   : null);
                row.put("pfTwoHanded", pf != null && pf.twoHanded() != null ? factorMap(pf.twoHanded()) : null);
                row.put("finishes", e.finishes(bd));
                LocalDate lastRaced = e.lastRaced();
                row.put("lastRaced", lastRaced != null ? lastRaced.toString() : null);
                PerformanceProfile prof = cache.profilesByBoatId().get(b.id());
                row.put("profile", prof != null ? prof.overallScore() : null);
                row.put("excluded", store.isBoatExcluded(b.id()));
                row.put("exclusionReason", store.boatExclusionReason(b.id()));
                return row;
            }).collect(Collectors.toList());

            if (hideEmpty && sort != null && !sort.isBlank())
                rows.removeIf(r -> isEmptyValue(r.get(sort)));

            writeJson(resp, paginate(rows, page, size));
        }
        else
        {
            String id = sub.startsWith("/") ? sub.substring(1) : sub;
            Boat boat = store.boats().get(boatKey(id));
            if (boat == null)
            {
                resp.sendError(404);
                return;
            }
            writeJsonFull(resp, boat);
        }
    }

    /**
     * The key of the boat with identity {@code id} in the store and analysis (its current
     * identity's ID): any identity ID, e.g. in an old link, refers to its boat.
     */
    private String boatKey(String id)
    {
        return id == null ? null : store.canonicalBoatId(id);
    }

    /**
     * A boat list row: the boat under its current identity, or one of its other identities
     * when identityId is set (with the span of that identity's races).
     */
    private record BoatListEntry(Boat boat, String identityId, IdentitySpan span)
    {
        Identity identity()
        {
            return identityId == null ? boat.identity() : boat.identities().get(identityId);
        }

        String name()
        {
            return identity().name();
        }

        String sailNumber()
        {
            return identity().sailNumber();
        }

        /** The row's clubs: its identity's, for a boat of several identities. */
        List<String> clubIds()
        {
            return boat.identities().size() > 1 ? identity().clubIds() : boat.clubIds();
        }

        String primaryClubId()
        {
            List<String> c = clubIds();
            return c.isEmpty() ? null : c.getFirst();
        }

        /** The row's finishes: its identity's races, for a boat of several identities. */
        int finishes(BoatDerived bd)
        {
            if (boat.identities().size() > 1)
                return span == null ? 0 : span.races();
            return bd != null ? bd.raceIds().size() : 0;
        }

        /** The date of this row's identity's last race, or null if it has none. */
        LocalDate lastRaced()
        {
            return span == null ? null : span.last();
        }

        /** When this identity was first used: its from date, else its first race. */
        LocalDate from()
        {
            Identity i = identity();
            return i.from() != null ? i.from() : span == null ? null : span.first();
        }

        /** When this identity was last used: its until date, else its last race. */
        LocalDate until()
        {
            Identity i = identity();
            return i.until() != null ? i.until() : span == null ? null : span.last();
        }
    }

    /** The first and last race an identity was entered in, and how many. */
    record IdentitySpan(LocalDate first, LocalDate last, int races)
    {
    }

    /** Every identity's span of races, by identity ID (identities with no races are absent). */
    private Map<String, IdentitySpan> identitySpans()
    {
        Map<String, IdentitySpan> spans = new HashMap<>();
        for (Race race : store.races().values())
        {
            if (race.date() == null || race.divisions() == null)
                continue;
            for (Division d : race.divisions())
                for (Finisher f : d.finishers())
                    spans.merge(f.identityId(), new IdentitySpan(race.date(), race.date(), 1), (a, b) -> new IdentitySpan(
                        a.first().isBefore(b.first()) ? a.first() : b.first(),
                        a.last().isAfter(b.last()) ? a.last() : b.last(), a.races() + b.races()));
        }
        return spans;
    }

    /** A boat's identities, oldest first, as JSON, with when each raced. */
    private List<Map<String, Object>> identitiesJson(Boat boat, Map<String, IdentitySpan> spans)
    {
        List<Map<String, Object>> out = new ArrayList<>();
        String current = boat.currentId();
        boat.identities().forEach((id, i) ->
        {
            IdentitySpan span = spans.get(id);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", id);
            m.put("sailNumber", i.sailNumber());
            m.put("name", i.name());
            m.put("current", id.equals(current));
            if (i.from() != null) m.put("from", i.from().toString());
            if (i.until() != null) m.put("until", i.until().toString());
            if (span != null)
            {
                m.put("firstRace", span.first().toString());
                m.put("lastRace", span.last().toString());
                m.put("races", span.races());
            }
            m.put("clubIds", i.clubIds());
            m.put("clubsCurated", i.clubsCurated());
            m.put("aliases", i.aliases().stream().map(a ->
            {
                Map<String, Object> am = new LinkedHashMap<>();
                if (a.sailNumber() != null) am.put("sailNumber", a.sailNumber());
                if (a.name() != null) am.put("name", a.name());
                return am;
            }).toList());
            out.add(m);
        });
        return out;
    }

    /**
     * Resolve the {@code dupeFilter} query parameter to the set of boat IDs that match.
     * Returns {@code null} when no filter is requested (caller treats null as "all boats").
     * For the {@code sailDesign*} modes, boats with a null designId are excluded — a missing
     * design is not a duplicate-design candidate.
     */
    private Set<String> computeDupeCandidates(String dupeFilter)
    {
        if (dupeFilter == null || dupeFilter.isEmpty())
            return null;
        return switch (dupeFilter)
        {
            case "sail" ->
            {
                Set<String> dupeSailNums = store.boats().values().stream()
                    .collect(Collectors.groupingBy(Boat::sailNumber, Collectors.counting()))
                    .entrySet().stream()
                    .filter(e -> e.getValue() > 1)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toSet());
                yield store.boats().values().stream()
                    .filter(b -> dupeSailNums.contains(b.sailNumber()))
                    .map(Boat::id)
                    .collect(Collectors.toCollection(HashSet::new));
            }
            // sailName / sailDesign use normalised name (lowercase, alnum-only) so that
            // "Raging Bull" matches "ragingbull" etc. — same rule importers use to dedupe.
            case "sailName" ->
            {
                Map<String, List<Boat>> bySailName = store.boats().values().stream()
                    .collect(Collectors.groupingBy(
                        b -> b.sailNumber() + "|" + IdGenerator.normaliseName(b.name())));
                yield bySailName.values().stream()
                    .filter(grp -> grp.size() > 1)
                    .filter(grp -> grp.stream().map(Boat::designId).distinct().count() > 1)
                    .flatMap(List::stream)
                    .map(Boat::id)
                    .collect(Collectors.toCollection(HashSet::new));
            }
            case "sailDesign" ->
            {
                Map<String, List<Boat>> bySailDesign = store.boats().values().stream()
                    .filter(b -> b.designId() != null)
                    .collect(Collectors.groupingBy(b -> b.sailNumber() + "|" + b.designId()));
                yield bySailDesign.values().stream()
                    .filter(grp -> grp.size() > 1)
                    .filter(grp -> grp.stream()
                        .map(b -> IdGenerator.normaliseName(b.name()))
                        .distinct().count() > 1)
                    .flatMap(List::stream)
                    .map(Boat::id)
                    .collect(Collectors.toCollection(HashSet::new));
            }
            case "sailDesignName" ->
            {
                // Pairwise substring scan within each (sail, design) bucket. O(n²) per
                // bucket but buckets are tiny — almost always 2-3 boats.
                Map<String, List<Boat>> bySailDesign = store.boats().values().stream()
                    .filter(b -> b.designId() != null)
                    .collect(Collectors.groupingBy(b -> b.sailNumber() + "|" + b.designId()));
                Set<String> hits = new HashSet<>();
                for (List<Boat> grp : bySailDesign.values())
                {
                    if (grp.size() < 2)
                        continue;
                    for (int i = 0; i < grp.size(); i++)
                    {
                        String ni = IdGenerator.normaliseName(grp.get(i).name());
                        if (ni.isEmpty())
                            continue;
                        for (int j = i + 1; j < grp.size(); j++)
                        {
                            String nj = IdGenerator.normaliseName(grp.get(j).name());
                            if (nj.isEmpty())
                                continue;
                            if (ni.contains(nj) || nj.contains(ni))
                            {
                                hits.add(grp.get(i).id());
                                hits.add(grp.get(j).id());
                            }
                        }
                    }
                }
                yield hits;
            }
            case "rename" -> renameCandidates();
            case "sameCert" -> sameCertificateCandidates();
            default -> null; // unknown value → no filter, same as omitted
        };
    }

    /**
     * Boats carrying the same certificate as another boat: the same certificate number (ORC,
     * AMS), or for other certificates (IRC, and those whose number is made up from the year and
     * rating) the same year, variant and rating together with the same sail number or name.
     * Finds one boat entered with different details, e.g. under two designs.
     */
    /**
     * True for a number the certifying body issued (ORC "261233", AMS "28136-ns"), false for
     * one made up from the year and rating ("irc-inferred-2022-1.2700", "ty-ams-2026-0.8980"),
     * which unrelated boats with the same rating share.
     */
    static boolean isRealCertificateNumber(String number)
    {
        return number != null && !number.isBlank() && Character.isDigit(number.trim().charAt(0));
    }

    Set<String> sameCertificateCandidates()
    {
        // A certificate with a real number (ORC, AMS) is one boat's, whatever its details; any
        // other (IRC, and numbers made up from the year and rating) is matched by system, year,
        // variant and rating, which boats of a one-design class share, so it also needs the
        // same sail number or name.
        Map<String, Set<String>> byNumber = new HashMap<>();
        Map<String, List<Boat>> byRating = new HashMap<>();
        for (Boat b : store.boats().values())
        {
            for (Certificate c : b.certificates())
            {
                if (isRealCertificateNumber(c.certificateNumber()))
                    byNumber.computeIfAbsent(c.system() + "|" + c.certificateNumber().trim(), k -> new HashSet<>()).add(b.id());
                else
                {
                    String key = c.system() + "|" + c.year() + "|" + c.nonSpinnaker() + "|" + c.twoHanded()
                        + "|" + String.format("%.4f", c.value());
                    List<Boat> list = byRating.computeIfAbsent(key, k -> new ArrayList<>());
                    if (!list.contains(b))
                        list.add(b);
                }
            }
        }
        Set<String> hits = new HashSet<>();
        for (Set<String> ids : byNumber.values())
            if (ids.size() > 1)
                hits.addAll(ids);
        for (List<Boat> grp : byRating.values())
        {
            for (int i = 0; i < grp.size(); i++)
            {
                Boat a = grp.get(i);
                for (int j = i + 1; j < grp.size(); j++)
                {
                    Boat b = grp.get(j);
                    boolean sameSail = IdGenerator.normaliseSailNumber(a.sailNumber())
                        .equalsIgnoreCase(IdGenerator.normaliseSailNumber(b.sailNumber()));
                    boolean sameName = IdGenerator.normaliseName(a.name()).equals(IdGenerator.normaliseName(b.name()));
                    if (sameSail || sameName)
                    {
                        hits.add(a.id());
                        hits.add(b.id());
                    }
                }
            }
        }
        return hits;
    }

    /**
     * Boats that look like one boat renamed: the same sail number and design as another boat,
     * a different normalised name, and racing periods that do not overlap (one boat's last
     * race is before the other's first). Boats with no dated races are left out, since there
     * is nothing to say when they raced, and so are boats with no sail number, which share
     * one only by having none.
     */
    Set<String> renameCandidates()
    {
        Map<String, List<Boat>> bySailDesign = store.boats().values().stream()
            .filter(b -> b.designId() != null && b.sailNumber() != null && !b.sailNumber().isBlank())
            .collect(Collectors.groupingBy(b -> b.sailNumber() + "|" + b.designId()));
        Set<String> inGroups = new HashSet<>();
        for (List<Boat> grp : bySailDesign.values())
            if (grp.size() > 1)
                grp.forEach(b -> inGroups.add(b.id()));

        // First and last race date of each boat in a group, in one pass over the races.
        Map<String, LocalDate[]> range = new HashMap<>();
        for (Race race : store.races().values())
        {
            if (race.date() == null)
                continue;
            for (Division d : race.divisions())
                for (Finisher f : d.finishers())
                    if (inGroups.contains(f.boatId()))
                        range.merge(f.boatId(), new LocalDate[]{race.date(), race.date()}, (a, b) -> new LocalDate[]{
                            a[0].isBefore(b[0]) ? a[0] : b[0], a[1].isAfter(b[1]) ? a[1] : b[1]});
        }

        Set<String> hits = new HashSet<>();
        for (List<Boat> grp : bySailDesign.values())
        {
            for (int i = 0; i < grp.size(); i++)
            {
                Boat a = grp.get(i);
                LocalDate[] ra = range.get(a.id());
                if (ra == null)
                    continue;
                for (int j = i + 1; j < grp.size(); j++)
                {
                    Boat b = grp.get(j);
                    LocalDate[] rb = range.get(b.id());
                    if (rb == null || IdGenerator.normaliseName(a.name()).equals(IdGenerator.normaliseName(b.name())))
                        continue;
                    if (ra[1].isBefore(rb[0]) || rb[1].isBefore(ra[0]))
                    {
                        hits.add(a.id());
                        hits.add(b.id());
                    }
                }
            }
        }
        return hits;
    }

    /**
     * GET /api/boats/{id}/reference — returns the three-variant reference factors for a boat.
     * <p>
     * Reads the {@link org.mortbay.sailing.pf.analysis.ReferenceFactors} from the analysis
     * cache and serialises spin, nonSpin, and twoHanded factors (value, weight, generation) along
     * with the current target IRC year. Returns 404 if the boat ID is not in the store.
     * If no RF has been computed yet all factor fields are null.
     */
    private void handleBoatReference(String id, HttpServletResponse resp) throws IOException
    {
        if (store.boats().get(boatKey(id)) == null)
        {
            resp.sendError(404);
            return;
        }
        BoatDerived bd = cache.boatDerived().get(id);
        ReferenceFactors factors = bd != null ? bd.referenceFactors() : null;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("boatId", id);
        result.put("currentYear", cache.targetYear());
        result.put("spin",      factors != null ? factorMap(factors.spin(),      factors.spinGeneration())      : null);
        result.put("nonSpin",   factors != null ? factorMap(factors.nonSpin(),   factors.nonSpinGeneration())   : null);
        result.put("twoHanded", factors != null ? factorMap(factors.twoHanded(), factors.twoHandedGeneration()) : null);
        writeJson(resp, result);
    }

    /**
     * GET /api/boats/{id}/pf — returns the full PF detail panel for a boat.
     * <p>
     * Assembles a response containing:
     * <ul>
     *   <li>Spin, nonSpin, and twoHanded PF factors (value, weight, referenceDelta, raceCount)</li>
     *   <li>The corresponding RF factors for side-by-side comparison in the UI</li>
     *   <li>All per-race residuals from the last PF run (raceId, division, date, variant,
     *       residual, weight) for the boat's performance history chart</li>
     *   <li>The fleet-relative performance profile (diversity, consistency, overall score)
     *       if one has been computed</li>
     * </ul>
     * Returns 404 if the boat ID is unknown. All factor and profile fields are null if the
     * PF optimiser has not yet run.
     */
    private void handleBoatPf(String id, HttpServletResponse resp) throws IOException
    {
        Boat boat = store.boats().get(boatKey(id));
        if (boat == null)
        {
            resp.sendError(404);
            return;
        }
        BoatDerived bd = cache.boatDerived().get(id);
        BoatPf pf = bd != null ? bd.pf() : null;
        ReferenceFactors rf = bd != null ? bd.referenceFactors() : null;

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("boatId", id);
        result.put("boatName", boat.name());
        result.put("links", boatLinks(boat));
        result.put("currentYear", cache.targetYear());

        result.put("spin", pfVariantMap(pf != null ? pf.spin() : null,
            pf != null ? pf.referenceDeltaSpin() : 0.0,
            pf != null ? pf.spinRaceCount() : 0));
        result.put("nonSpin", pfVariantMap(pf != null ? pf.nonSpin() : null,
            pf != null ? pf.referenceDeltaNonSpin() : 0.0,
            pf != null ? pf.nonSpinRaceCount() : 0));
        result.put("twoHanded", pfVariantMap(pf != null ? pf.twoHanded() : null,
            pf != null ? pf.referenceDeltaTwoHanded() : 0.0,
            pf != null ? pf.twoHandedRaceCount() : 0));

        // Reference factors for comparison (include generation for display)
        result.put("rfSpin",      rf != null ? factorMap(rf.spin(),      rf.spinGeneration())      : null);
        result.put("rfNonSpin",   rf != null ? factorMap(rf.nonSpin(),   rf.nonSpinGeneration())   : null);
        result.put("rfTwoHanded", rf != null ? factorMap(rf.twoHanded(), rf.twoHandedGeneration()) : null);

        // Residuals
        List<EntryResidual> residuals = cache.residualsByBoatId().get(id);
        if (residuals != null)
        {
            List<Map<String, Object>> resList = new ArrayList<>();
            for (EntryResidual r : residuals)
            {
                Race race = store.races().get(r.raceId());
                String rName = raceName(race);
                String sId = null;
                String sName = null;
                if (race != null && race.seriesIds() != null && !race.seriesIds().isEmpty())
                {
                    sId = race.seriesIds().getFirst();
                    var club = store.clubs().get(race.clubId());
                    if (club != null && club.series() != null)
                        for (var s : club.series())
                            if (sId.equals(s.id())) { sName = s.name(); break; }
                    if (sName == null) sName = sId;
                }
                Map<String, Object> rm = new LinkedHashMap<>();
                rm.put("raceId",       r.raceId());
                rm.put("raceName",     rName);
                rm.put("seriesId",     sId);
                rm.put("seriesName",   sName);
                rm.put("division",     r.divisionName());
                rm.put("date",         r.raceDate().toString());
                rm.put("nonSpinnaker", r.nonSpinnaker());
                rm.put("twoHanded",    r.twoHanded());
                rm.put("residual",     r.residual());
                rm.put("weight",       r.weight());
                resList.add(rm);
            }
            result.put("residuals", resList);
        }
        else
        {
            result.put("residuals", List.of());
        }

        // Performance profile — computed fleet-wide after PF run, read from cache
        PerformanceProfile profile = cache.profilesByBoatId().get(id);
        if (profile != null)
            result.put("profile", profileMap(profile));

        // PF as at 1 July of each past season (PfHistory), oldest first
        result.put("pfHistory", cache.pfHistory().forBoat(id));
        // Renames (dated aliases), marked on the PF history
        // The boat's identities (names it raced under), marked on the PF history
        result.put("identities", boat.identities().size() > 1 ? identitiesJson(boat, identitySpans()) : List.of());
        result.put("certificates", certificateHistory(boat));

        writeJson(resp, result);
    }

    /**
     * All the certificates of a boat's identities, newest first, each with its IRC equivalent
     * for its own year and variant ({@link ReferenceNetworkBuilder#ircEquivalent}).
     */
    private List<Map<String, Object>> certificateHistory(Boat boat)
    {
        ConversionGraph graph = cache.conversionGraph();
        List<Map<String, Object>> list = new ArrayList<>();
        for (Identity identity : boat.identities().values())
        {
            for (Certificate c : identity.certificates())
            {
                Map<String, Object> cm = new LinkedHashMap<>();
                cm.put("system",          c.system());
                cm.put("year",            c.year());
                cm.put("value",           c.value());
                cm.put("nonSpinnaker",    c.nonSpinnaker());
                cm.put("twoHanded",       c.twoHanded());
                cm.put("club",            c.club());
                cm.put("windwardLeeward", c.windwardLeeward());
                cm.put("certificateNumber", c.certificateNumber());
                cm.put("expiryDate",      c.expiryDate() != null ? c.expiryDate().toString() : null);
                cm.put("name",            identity.name());
                cm.put("sailNumber",      identity.sailNumber());
                Factor irc = ReferenceNetworkBuilder.ircEquivalent(c, graph);
                cm.put("irc", irc != null ? Map.of("value", irc.value(), "weight", irc.weight()) : null);
                list.add(cm);
            }
        }
        list.sort(Comparator.comparing((Map<String, Object> m) -> (Integer) m.get("year")).reversed()
            .thenComparing(m -> (String) m.get("system")));
        return list;
    }

    /**
     * GET /api/boats/{id}/profile — returns just the fleet-relative performance profile
     * (six 0..1 scores plus overall) for a boat, or {@code profile: null} if no profile has
     * been computed yet. Lighter than {@code /pf} because it skips factors and residuals;
     * intended for hover-popup consumers that only need the radar values. Returns 404 if the
     * boat ID is unknown.
     */
    private void handleBoatProfile(String id, HttpServletResponse resp) throws IOException
    {
        Boat boat = store.boats().get(boatKey(id));
        if (boat == null)
        {
            resp.sendError(404);
            return;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("boatId", id);
        result.put("boatName", boat.name());
        PerformanceProfile profile = cache.profilesByBoatId().get(id);
        result.put("profile", profile != null ? profileMap(profile) : null);
        writeJson(resp, result);
    }

    /**
     * GET /api/boats/{id}/identities — the boat's identities, oldest first: each with its sail
     * number, name, optional from/until, when it first and last raced, clubs and aliases, and
     * which is current. 404 if no boat has the identity.
     */
    private void handleBoatIdentities(String id, HttpServletResponse resp) throws IOException
    {
        Boat boat = store.boat(id);
        if (boat == null)
        {
            resp.sendError(404);
            return;
        }
        writeJson(resp, identitiesJson(boat, identitySpans()));
    }

    /**
     * GET /api/boats/merge-plan?keep={id}&merge={id},{id} — what merging these boats into
     * {@code keep} would be: each boat's design and racing period (first and last race), and
     * {@code looksLikeRename}: all the boats raced in periods that do not overlap and have
     * compatible designs, so they look like one boat renamed (link identities) rather than
     * misspellings (merge as spelling). {@code sameDesign} is false if two have different
     * designs, which a link refuses.
     */
    private void handleBoatMergePlan(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        Boat keep = store.boat(String.valueOf(req.getParameter("keep")));
        String merge = req.getParameter("merge");
        if (keep == null || merge == null || merge.isBlank())
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", "keep and merge are required"));
            return;
        }
        Map<String, IdentitySpan> spans = identitySpans();
        List<Boat> all = new ArrayList<>();
        all.add(keep);
        for (String id : merge.split(","))
        {
            Boat b = store.boat(id.trim());
            if (b != null && !store.canonicalBoatId(b.id()).equals(store.canonicalBoatId(keep.id())))
                all.add(b);
        }
        List<Map<String, Object>> boats = new ArrayList<>();
        List<IdentitySpan> periods = new ArrayList<>();
        java.util.Set<String> designs = new java.util.HashSet<>();
        for (Boat b : all)
        {
            IdentitySpan period = null;
            for (String identityId : b.identities().keySet())
            {
                IdentitySpan sp = spans.get(identityId);
                if (sp != null)
                    period = period == null ? sp : new IdentitySpan(
                        sp.first().isBefore(period.first()) ? sp.first() : period.first(),
                        sp.last().isAfter(period.last()) ? sp.last() : period.last(), period.races() + sp.races());
            }
            if (period != null)
                periods.add(period);
            if (b.designId() != null)
                designs.add(b.designId());
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", b.id());
            m.put("sailNumber", b.sailNumber());
            m.put("name", b.name());
            m.put("designId", b.designId());
            m.put("identities", b.identities().size());
            m.put("firstRace", period == null ? null : period.first().toString());
            m.put("lastRace", period == null ? null : period.last().toString());
            boats.add(m);
        }
        periods.sort(Comparator.comparing(IdentitySpan::first));
        boolean overlap = false;
        for (int i = 1; i < periods.size(); i++)
            overlap |= !periods.get(i).first().isAfter(periods.get(i - 1).last());
        boolean sameDesign = designs.size() <= 1;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("keepId", keep.id());
        result.put("boats", boats);
        result.put("sameDesign", sameDesign);
        result.put("looksLikeRename", sameDesign && !overlap && periods.size() == all.size());
        writeJson(resp, result);
    }

    /**
     * POST /api/boats/identities — edits a boat's identities. Body: {@code {boatId, current?,
     * identities: [{id, from?, until?, aliases?: [{sailNumber?, name?}], clubIds?, sailNumber?,
     * name?}]}}: each listed identity gets those dates (absent or blank clears them) and, if
     * given, exactly those aliases and those clubs (curated); {@code current} makes that
     * identity the current one (the boat's name). A changed sail number or name renames the
     * identity (its ID changes, the old ones become an alias, its results follow). Aliases
     * affect future imports only: existing boats are not merged or split.
     */
    @SuppressWarnings("unchecked")
    private void handleEditBoatIdentities(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            Boat boat = store.boat(String.valueOf(body.get("boatId")));
            if (boat == null)
            {
                resp.setStatus(404);
                writeJson(resp, Map.of("error", "Boat not found: " + body.get("boatId")));
                return;
            }
            Map<String, Identity> identities = new LinkedHashMap<>(boat.identities());
            if (body.get("identities") instanceof List<?> list)
            {
                for (Map<String, Object> e : (List<Map<String, Object>>) list)
                {
                    String id = (String) e.get("id");
                    Identity i = identities.get(id);
                    if (i == null)
                        throw new IllegalArgumentException(id + " is not an identity of " + boat.id());
                    i = i.withDates(parseOptionalDate(e.get("from")), parseOptionalDate(e.get("until")));
                    if (e.get("aliases") instanceof List<?> aliases)
                    {
                        List<BoatAlias> parsed = new ArrayList<>();
                        for (Map<String, Object> a : (List<Map<String, Object>>) aliases)
                        {
                            String sail = (String) a.get("sailNumber");
                            String name = (String) a.get("name");
                            if ((sail == null || sail.isBlank()) && (name == null || name.isBlank()))
                                continue;
                            BoatAlias alias = new BoatAlias(sail, name);
                            if (parsed.stream().noneMatch(alias::sameAs) && !alias.sameAs(new BoatAlias(i.sailNumber(), i.name())))
                                parsed.add(alias);
                        }
                        i = i.withAliases(parsed);
                    }
                    if (e.get("clubIds") instanceof List<?> clubs)
                    {
                        List<String> chosen = new ArrayList<>();
                        for (Object o : clubs)
                            if (o != null && !o.toString().isBlank() && !chosen.contains(o.toString().trim()))
                                chosen.add(o.toString().trim());
                        if (!chosen.equals(i.clubIds()) || !i.clubsCurated())
                            i = i.withCuratedClubIds(List.copyOf(chosen));
                    }
                    identities.put(id, i);
                }
            }
            Object current = body.get("current");
            if (current instanceof String c && identities.containsKey(c) && !c.equals(boat.currentId()))
            {
                Identity moved = identities.remove(c);
                identities.put(c, moved);
            }
            Boat updated = boat.withIdentities(identities).withLastUpdated(java.time.Instant.now()).withLoadedAt(null);
            store.putBoat(updated);
            // Renames last: each changes that identity's ID
            if (body.get("identities") instanceof List<?> list)
                for (Map<String, Object> e : (List<Map<String, Object>>) list)
                {
                    Identity i = identities.get((String) e.get("id"));
                    String sail = e.get("sailNumber") instanceof String x && !x.isBlank() ? x.trim() : i.sailNumber();
                    String name = e.get("name") instanceof String x && !x.isBlank() ? x.trim() : i.name();
                    if (!Objects.equals(sail, i.sailNumber()) || !Objects.equals(name, i.name()))
                        updated = store.renameIdentity((String) e.get("id"), sail, name);
                }
            store.save();
            cache.refreshIndexes();
            writeJson(resp, Map.of("ok", true, "boatId", store.canonicalBoatId(updated.id())));
        }
        catch (IllegalArgumentException | java.time.format.DateTimeParseException e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/boats/unlink — an identity leaves its boat and becomes a boat of its own, with
     * its results. Body: {@code {identityId}}.
     */
    @SuppressWarnings("unchecked")
    private void handleUnlinkIdentity(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            Boat alone = store.unlinkIdentity(String.valueOf(body.get("identityId")));
            store.save();
            cache.refreshIndexes();
            writeJson(resp, Map.of("ok", true, "boatId", alone.id()));
        }
        catch (IllegalArgumentException e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    private static LocalDate parseOptionalDate(Object v)
    {
        return v == null || v.toString().isBlank() ? null : LocalDate.parse(v.toString().trim());
    }

    /**
     * The links shown with a boat: its stored links, then one per official ORC certificate
     * (newest first), derived from the certificate's dxtID rather than stored.
     */
    static List<Link> boatLinks(Boat boat)
    {
        List<Link> links = new ArrayList<>(boat.links());
        boat.certificates().stream()
            .filter(c -> c.publicUrl() != null)
            .sorted(Comparator.comparingInt(Certificate::year).reversed())
            .forEach(c -> links.add(new Link(c.publicUrl(), certificateLabel(c), "ORC")));
        return Link.normalise(links);
    }

    /**
     * E.g. "ORC 2025" or "ORC club 2025". One ORC certificate (dxtID) is stored as a row per
     * variant (spin, non-spin, double handed, …), so the label names only the certificate.
     */
    private static String certificateLabel(Certificate c)
    {
        return c.system() + (c.club() ? " club " : " ") + c.year();
    }

    private Map<String, Object> pfVariantMap(Factor f, double referenceDelta, int raceCount)
    {
        if (f == null) return null;
        if (Double.isNaN(f.value()) || Double.isNaN(f.weight())) return null;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("value", f.value());
        m.put("weight", f.weight());
        m.put("referenceDelta", referenceDelta);
        m.put("raceCount", raceCount);
        return m;
    }

    /**
     * GET /api/designs/{id}/profile — the design profile (six 0..1 scores plus overall and the
     * active boat count) for a design, or {@code profile: null} if it has fewer than
     * {@value DesignProfileBuilder#MIN_ACTIVE_BOATS} active boats or no PF run has happened.
     * Returns 404 if the design ID is unknown.
     */
    private void handleDesignProfile(String id, HttpServletResponse resp) throws IOException
    {
        Design design = store.designs().get(id);
        if (design == null)
        {
            resp.sendError(404);
            return;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("designId", id);
        result.put("designName", design.canonicalName());
        result.put("links", design.links());
        result.put("flags", designFlags(id, null));
        DesignProfile profile = cache.profilesByDesignId().get(id);
        result.put("profile", profile != null ? designProfileMap(profile) : null);
        DesignProfileBuilder.DesignYear year = cache.designYear(id);
        result.put("designYear", year == null ? null
            : Map.of("year", year.year(), "source", year.source(), "boats", year.boats()));
        writeJson(resp, result);
    }

    /**
     * The links of an edit request: a JSON array of {@code {url, label, source}} objects in display
     * order. A link without a source keeps the source of the same URL in {@code existing}, else is
     * {@code manual}; a harvester applying its links names itself as the source.
     * Blank URLs are skipped and duplicate URLs dropped.
     *
     * @throws IllegalArgumentException if a URL is not an absolute http(s) URL
     */
    static List<Link> parseLinks(Object raw, List<Link> existing)
    {
        if (!(raw instanceof List<?> list))
            return List.of();
        Map<String, Link> byUrl = new LinkedHashMap<>();
        for (Link l : existing)
            byUrl.put(l.url(), l);
        List<Link> links = new ArrayList<>();
        for (Object o : list)
        {
            if (!(o instanceof Map<?, ?> m))
                continue;
            String url = m.get("url") == null ? "" : m.get("url").toString().trim();
            if (url.isEmpty())
                continue;
            if (!Link.isValidUrl(url))
                throw new IllegalArgumentException("Not an http(s) URL: " + url);
            String label = m.get("label") == null ? null : m.get("label").toString();
            Link old = byUrl.get(url);
            String source = m.get("source") != null ? m.get("source").toString()
                : old != null ? old.source() : Link.MANUAL;
            links.add(new Link(url, label, source));
        }
        return Link.normalise(links);
    }

    /** A manual design year from an edit request: a year 1850–2100, or null (blank clears it). */
    private static Integer parseDesignYear(Object v)
    {
        if (v == null || v.toString().isBlank())
            return null;
        int year = (int) Double.parseDouble(v.toString().trim());
        if (year < 1850 || year > 2100)
            throw new IllegalArgumentException("designYear must be a year between 1850 and 2100");
        return year;
    }

    private Map<String, Object> designProfileMap(DesignProfile p)
    {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("quantity",     p.quantity());
        m.put("ubiquity",     p.ubiquity());
        m.put("frequency",    p.frequency());
        m.put("results",      p.results());
        m.put("consistency",  p.consistency());
        m.put("modern",       p.modern());
        m.put("overallScore", p.overallScore());
        m.put("activeBoats",  p.activeBoats());
        return m;
    }

    private Map<String, Object> profileMap(PerformanceProfile p)
    {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("frequency",    p.frequency());
        m.put("diversity",    p.diversity());
        m.put("consistency",  p.consistency());
        m.put("stability",    p.stability());
        m.put("chaotic", p.chaotic());
        m.put("results",      p.results());
        m.put("overallScore", p.overallScore());
        return m;
    }

    /**
     * GET /api/clubs[/{id}] — club listing or single-club detail.
     * <p>
     * <b>List</b>: merges the in-memory club seed with persisted club records (persisted wins on
     * conflict), then filters and paginates. Supports free-text search ({@code q} matches id,
     * shortName, or longName), {@code showExcluded} (default false hides excluded clubs), and
     * {@code excludeNulls}. Each row includes race count, boat count, non-catch-all series count,
     * and the excluded flag.
     * <p>
     * <b>Detail</b>: returns the raw club record as JSON; 404 if not found.
     */
    private void handleClubs(String sub, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if ("/emails".equals(sub))
        {
            handleClubEmails(req, resp);
            return;
        }
        if (sub.isEmpty() || "/".equals(sub))
        {
            int page = parseIntParam(req, "page", 0);
            int size = parseIntParam(req, "size", DEFAULT_PAGE_SIZE);
            String q = req.getParameter("q");
            String sort = req.getParameter("sort");
            boolean asc = !"desc".equals(req.getParameter("dir"));
            String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;
            boolean showExcluded = "true".equals(req.getParameter("showExcluded"));
            boolean hideEmpty = "true".equals(req.getParameter("hideEmpty"));
            String filterId = req.getParameter("id");

            // Merge persisted clubs and seed stubs into a unified view
            Map<String, Club> all = new LinkedHashMap<>(store.clubSeed());
            all.putAll(store.clubs());  // persisted overrides seed

            // Clubs with a race this year from each feed (SailSys, TopYacht) — see Club.hasCurrentFeed
            int year = LocalDate.now().getYear();
            Set<String> sailsysThisYear = clubsRacedInYear(year, "SailSys");
            Set<String> topyachtThisYear = clubsRacedInYear(year, "TopYacht");

            List<Map<String, Object>> rows = all.values().stream()
                .filter(c -> filterId == null || filterId.equals(c.id()))
                .filter(c -> showExcluded || !c.excluded())
                .filter(c -> lower == null
                    || c.id().toLowerCase().contains(lower)
                    || (c.shortName() != null && c.shortName().toLowerCase().contains(lower))
                    || (c.longName() != null && c.longName().toLowerCase().contains(lower)))
                .map(c ->
                {
                    // Count races and boats for this club
                    long raceCount = store.races().values().stream()
                        .filter(r -> c.id().equals(r.clubId()))
                        .count();
                    long boatCount = store.boats().values().stream()
                        .filter(b -> b.hasClub(c.id()))
                        .count();

                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("id", c.id());
                    row.put("shortName", c.shortName());
                    row.put("longName", c.longName());
                    row.put("state", c.state());
                    row.put("email", c.email());
                    row.put("topyachtGroups", topyachtGroupMaps(c.topyachtGroups()));
                    row.put("sailsysEvents", sailsysEventMaps(c.sailsysEvents()));
                    long seriesCount = c.series() == null ? 0
                        : c.series().stream().filter(s -> !s.isCatchAll()).count();
                    row.put("boats", boatCount > 0 ? boatCount : null);
                    row.put("series", seriesCount > 0 ? seriesCount : null);
                    row.put("races", raceCount);
                    row.put("excluded", c.excluded());
                    row.put("currentFeed", c.hasCurrentFeed(year,
                        sailsysThisYear.contains(c.id()), topyachtThisYear.contains(c.id())));
                    return row;
                })
                .collect(Collectors.toList());

            if (sort != null && !sort.isBlank())
                rows.sort(mapComparator(sort, asc));

            if (hideEmpty && sort != null && !sort.isBlank())
                rows.removeIf(r -> isEmptyValue(r.get(sort)));

            writeJson(resp, paginate(rows, page, size));
        }
        else
        {
            String id = sub.startsWith("/") ? sub.substring(1) : sub;
            // Check persisted clubs first, then seed
            Club club = store.clubs().get(id);
            if (club == null)
                club = store.clubSeed().get(id);
            if (club == null)
            {
                resp.sendError(404);
                return;
            }
            // Manually build the response: longName/state/excluded/email/aliases/topyachtGroups
            // are @JsonIgnore on Club (YAML-owned, not persisted to JSON), so direct Jackson
            // serialization would strip them from the API response.
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("id", club.id());
            body.put("shortName", club.shortName());
            body.put("longName", club.longName());
            body.put("state", club.state());
            body.put("excluded", club.excluded());
            body.put("email", club.email());
            body.put("aliases", club.aliases());
            body.put("topyachtGroups", topyachtGroupMaps(club.topyachtGroups()));
            body.put("sailsysEvents", sailsysEventMaps(club.sailsysEvents()));
            body.put("series", club.series());
            writeJson(resp, body);
        }
    }

    /**
     * GET /api/clubs/emails — authenticated; returns email list for selected ids or current filter.
     */
    private void handleClubEmails(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if (!isAuthenticated(req))
        {
            resp.sendError(HttpServletResponse.SC_UNAUTHORIZED);
            return;
        }

        Map<String, Club> all = new LinkedHashMap<>(store.clubSeed());
        all.putAll(store.clubs());

        String idsParam = req.getParameter("ids");
        List<String> emails;

        if (idsParam != null && !idsParam.isBlank())
        {
            Set<String> ids = new HashSet<>(Arrays.asList(idsParam.split(",")));
            emails = ids.stream()
                .map(id ->
                {
                    Club c = all.get(id.trim());
                    return c != null ? c.email() : null;
                })
                .filter(e -> e != null && !e.isBlank() && e.contains("@"))
                .distinct()
                .sorted()
                .collect(Collectors.toList());
        }
        else
        {
            String q = req.getParameter("q");
            String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;
            boolean showExcluded = "true".equals(req.getParameter("showExcluded"));

            emails = all.values().stream()
                .filter(c -> showExcluded || !c.excluded())
                .filter(c -> lower == null
                    || c.id().toLowerCase().contains(lower)
                    || (c.shortName() != null && c.shortName().toLowerCase().contains(lower))
                    || (c.longName() != null && c.longName().toLowerCase().contains(lower)))
                .map(Club::email)
                .filter(e -> e != null && !e.isBlank())
                .distinct()
                .sorted()
                .collect(Collectors.toList());
        }

        writeJson(resp, Map.of("emails", emails));
    }

    /**
     * POST /api/designs/ignore — sets the ignored flag for one or more designs.
     * <p>
     * Accepts JSON body with {@code id} (single) or {@code ids} (array) plus a boolean
     * {@code ignored}. Setting to true cascades: every boat of that design has its
     * designId stripped, and collisions on the resulting {@code sailNo-name} id merge
     * the two records. Setting to false only toggles the flag — previously de-designed
     * boats are not restored. Returns {@code {ok, ignored, count}} on success. Persists
     * entity changes via {@code store.save()} and the flag itself via exclusions.yaml.
     */
    @SuppressWarnings("unchecked")
    private void handleSetDesignIgnored(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> ids = readIds(body, "id", "ids");
            if (ids.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "id or ids is required"));
                return;
            }
            boolean ignored = Boolean.TRUE.equals(body.get("ignored"));
            for (String id : ids)
                store.setDesignIgnored(id, ignored);
            if (ignored)
                store.save();
            if (cache != null)
                cache.refreshIndexes();
            writeJson(resp, Map.of("ok", true, "ignored", ignored, "count", ids.size()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/clubs/edit — edits a club's shortName, longName, state, email, and/or
     * topyacht URLs.
     * <p>
     * Accepts JSON with {@code clubId} (current id), and any of {@code shortName},
     * {@code longName}, {@code state}, {@code email}, {@code topyachtGroups} (array of
     * {@code {prefix, name, mergeDivisions, urls}} objects — a blank prefix is derived from
     * the group's first URL). Responds 404 if the club is unknown, 400 for validation errors.
     */
    @SuppressWarnings("unchecked")
    private void handleEditClub(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String clubId = (String)body.get("clubId");
            if (clubId == null || clubId.isBlank())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "clubId is required"));
                return;
            }

            Club club = store.clubs().get(clubId);
            if (club == null)
            {
                Club seed = store.clubSeed().get(clubId);
                if (seed == null)
                {
                    resp.setStatus(404);
                    writeJson(resp, Map.of("error", "Club not found: " + clubId));
                    return;
                }
                club = seed;
            }

            String newShortName = body.containsKey("shortName")
                ? nullIfBlank((String)body.get("shortName")) : club.shortName();
            String newLongName = body.containsKey("longName")
                ? nullIfBlank((String)body.get("longName")) : club.longName();
            String newState = body.containsKey("state")
                ? nullIfBlank((String)body.get("state")) : club.state();
            String newEmail = body.containsKey("email")
                ? nullIfBlank((String)body.get("email")) : club.email();

            boolean topyachtTouched = body.containsKey("topyachtGroups");
            List<TopYachtGroup> newTopyachtGroups = club.topyachtGroups();
            if (topyachtTouched)
                newTopyachtGroups = readTopyachtGroups(body.get("topyachtGroups"), club.shortName());

            boolean sailsysTouched = body.containsKey("sailsysEvents");
            List<SailSysEvent> newSailsysEvents = club.sailsysEvents();
            if (sailsysTouched)
                newSailsysEvents = readSailsysEvents(body.get("sailsysEvents"));

            boolean shortNameChanged = !java.util.Objects.equals(newShortName, club.shortName());
            boolean metaChanged = !java.util.Objects.equals(newLongName, club.longName())
                || !java.util.Objects.equals(newState, club.state())
                || !java.util.Objects.equals(newEmail, club.email());
            boolean topyachtChanged = topyachtTouched
                && !java.util.Objects.equals(newTopyachtGroups,
                club.topyachtGroups() == null ? List.of() : club.topyachtGroups());

            boolean sailsysChanged = sailsysTouched
                && !java.util.Objects.equals(newSailsysEvents,
                club.sailsysEvents() == null ? List.of() : club.sailsysEvents());

            if (!shortNameChanged && !metaChanged && !topyachtChanged && !sailsysChanged)
            {
                writeJson(resp, Map.of("ok", true, "noop", true));
                return;
            }

            // longName, state, email, topyacht groups are YAML-owned — write to clubs.yaml.
            if (metaChanged)
                store.updateClubMeta(clubId, newLongName, newState, newEmail);
            if (topyachtChanged)
                store.updateClubTopyachtGroups(clubId, newTopyachtGroups);
            if (sailsysChanged)
                store.updateClubSailsysEvents(clubId, newSailsysEvents);

            // Re-fetch first so the edits above are kept
            if (shortNameChanged)
                store.putClub(store.clubs().get(clubId).withShortName(newShortName).withLoadedAt(null));
            store.save();

            if (cache != null)
                cache.refreshIndexes();

            writeJson(resp, Map.of("ok", true, "noop", false));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/series/edit — body {@code {seriesIds: [...], seriesType: "spin"|"ns"|"2h"|"mixed"|"unknown"}}.
     * Writes each series' type to clubs.yaml and re-applies it to the races held. Authentication
     * is enforced by {@link WriteAuthFilter}.
     */
    private void handleEditSeries(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            SeriesType type = SeriesType.parse((String)body.get("seriesType"));
            if (type == null)
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "seriesType must be one of spin, ns, 2h, mixed, unknown"));
                return;
            }
            List<String> seriesIds = new ArrayList<>();
            if (body.get("seriesIds") instanceof List<?> ids)
                ids.forEach(id -> { if (id != null) seriesIds.add(id.toString()); });
            if (seriesIds.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "seriesIds is required"));
                return;
            }
            int racesChanged = 0;
            for (String seriesId : seriesIds)
                racesChanged += store.setSeriesType(seriesId, type).size();
            if (cache != null)
                cache.refreshIndexes();
            writeJson(resp, Map.of("ok", true, "racesChanged", racesChanged));
        }
        catch (IllegalArgumentException e)
        {
            resp.setStatus(404);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/boats/resolve — read-only lookup of boats by sail number and/or name, for
     * loading a hand-written handicap file that has no boatIds. Body
     * {@code {rows: [{sailno, name}, ...]}}; returns {@code {boats: [...]}} in the same order,
     * each {@code {boatId, sailNumber, name}} or null when no unique boat matches. Tries
     * sail number + name, then sail number alone, then name alone — each must be unique.
     */
    private void handleResolveBoats(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<Map<String, Object>> out = new ArrayList<>();
            if (body.get("rows") instanceof List<?> rows)
            {
                for (Object o : rows)
                {
                    Map<?, ?> row = o instanceof Map<?, ?> m ? m : Map.of();
                    String sail = row.get("sailno") == null ? null : row.get("sailno").toString();
                    String name = row.get("name") == null ? null : row.get("name").toString();
                    Boat boat = resolveBoat(sail, name);
                    if (boat == null)
                    {
                        out.add(null);
                        continue;
                    }
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("boatId", boat.id());
                    m.put("sailNumber", boat.sailNumber());
                    m.put("name", boat.name());
                    out.add(m);
                }
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("boats", out);
            writeJson(resp, result);
        }
        catch (Exception e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    private Boat resolveBoat(String sail, String name)
    {
        boolean haveSail = sail != null && !sail.isBlank();
        boolean haveName = name != null && !name.isBlank();
        if (haveSail && haveName)
        {
            var both = store.findBoat(sail, name);
            if (both.isPresent())
                return both.get();
        }
        if (haveSail)
        {
            var bySail = store.findBoat(sail, null);
            if (bySail.isPresent())
                return bySail.get();
        }
        if (haveName)
            return store.findBoat(null, name).orElse(null);
        return null;
    }

    private static String nullIfBlank(String s)
    {
        return (s == null || s.isBlank()) ? null : s.trim();
    }

    /**
     * Serialises TopYacht groups for the clubs API: {@code [{prefix, name, urls}, …]}.
     */
    /** Serialises SailSys events for the clubs API: {@code [{key, name, clubId, seriesId}, …]}. */
    private static List<Map<String, Object>> sailsysEventMaps(List<SailSysEvent> events)
    {
        if (events == null)
            return List.of();
        List<Map<String, Object>> out = new ArrayList<>(events.size());
        for (SailSysEvent e : events)
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("key", e.key());
            m.put("name", e.name());
            m.put("clubId", e.clubId());
            m.put("seriesId", e.seriesId());
            m.put("url", SailSysImporter.eventUrl(e));
            out.add(m);
        }
        return out;
    }

    /**
     * Reads SailSys events from a request body. Each element carries a {@code clubId} or a
     * {@code seriesId} (and an optional {@code name}); the stable key is derived from
     * whichever it is, so the editor never has to invent one.
     */
    private static List<SailSysEvent> readSailsysEvents(Object raw)
    {
        if (!(raw instanceof List<?> list))
            return List.of();
        List<SailSysEvent> events = new ArrayList<>();
        for (Object element : list)
        {
            if (!(element instanceof Map<?, ?> m))
                continue;
            Integer clubId = positiveInt(m.get("clubId"));
            Integer seriesId = positiveInt(m.get("seriesId"));
            String name = m.get("name") == null ? null : m.get("name").toString().trim();
            if (clubId != null)
                events.add(SailSysEvent.ofClub(clubId, name));
            else if (seriesId != null)
                events.add(SailSysEvent.ofSeries(seriesId, name));
        }
        return org.mortbay.sailing.pf.store.DataStore.cleanSailsysEvents(events);
    }

    /** A positive integer from a JSON number or numeric string, else null. */
    private static Integer positiveInt(Object raw)
    {
        if (raw instanceof Number n)
            return n.intValue() > 0 ? n.intValue() : null;
        if (raw == null)
            return null;
        try
        {
            int v = Integer.parseInt(raw.toString().trim());
            return v > 0 ? v : null;
        }
        catch (NumberFormatException e)
        {
            return null;
        }
    }

    /**
     * Ids of clubs with a race in {@code year} imported from the feed whose source ids start with
     * {@code sourcePrefix} (a merged race lists several comma-separated source ids).
     */
    private Set<String> clubsRacedInYear(int year, String sourcePrefix)
    {
        return store.races().values().stream()
            .filter(r -> r.date() != null && r.date().getYear() == year)
            .filter(r -> r.source() != null
                && Arrays.stream(r.source().split(",")).anyMatch(s -> s.trim().startsWith(sourcePrefix)))
            .map(Race::clubId)
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());
    }

    private static List<Map<String, Object>> topyachtGroupMaps(List<TopYachtGroup> groups)
    {
        if (groups == null)
            return List.of();
        List<Map<String, Object>> out = new ArrayList<>(groups.size());
        for (TopYachtGroup g : groups)
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("prefix", g.prefix());
            m.put("name", g.name());
            m.put("mergeDivisions", g.mergeDivisions());
            m.put("urls", g.urls());
            out.add(m);
        }
        return out;
    }

    /**
     * Reads TopYacht groups from a request body. Each element is {@code {prefix, name, urls}};
     * {@code urls} may be an array or a newline-separated string. A blank prefix is derived
     * from the group's first URL so the editor can leave it empty for a new group. Groups with
     * no URLs are dropped.
     */
    private static List<TopYachtGroup> readTopyachtGroups(Object raw, String clubShortName)
    {
        List<TopYachtGroup> groups = new ArrayList<>();
        if (!(raw instanceof List<?> list))
            return List.of();
        for (Object element : list)
        {
            if (!(element instanceof Map<?, ?> m))
                continue;
            List<String> urls = new ArrayList<>();
            Object rawUrls = m.get("urls");
            if (rawUrls instanceof List<?> urlList)
            {
                for (Object u : urlList)
                {
                    if (u != null && !u.toString().isBlank())
                        urls.add(u.toString().trim());
                }
            }
            else if (rawUrls instanceof String urlText)
            {
                for (String u : urlText.split("\\R"))
                {
                    if (!u.isBlank())
                        urls.add(u.trim());
                }
            }
            if (urls.isEmpty())
                continue;
            String prefix = TopYachtPrefix.slug(
                m.get("prefix") == null ? "" : m.get("prefix").toString());
            if (prefix.isEmpty())
                prefix = TopYachtPrefix.derive(urls.getFirst(), clubShortName);
            String name = m.get("name") == null ? null : m.get("name").toString().trim();
            boolean merge = Boolean.TRUE.equals(m.get("mergeDivisions"))
                || "true".equalsIgnoreCase(String.valueOf(m.get("mergeDivisions")));
            groups.add(new TopYachtGroup(prefix, name, urls, merge));
        }
        return org.mortbay.sailing.pf.store.DataStore.cleanTopyachtGroups(groups);
    }

    /**
     * POST /api/clubs/import — runs the club-scoped importers (currently TopYacht only)
     * for the selected clubs.
     * <p>
     * Body: {@code {id}} or {@code {ids: [...]}}. Returns 202 with the new run's id and
     * status, or 409 if another import is already running. Authentication is enforced by
     * {@link WriteAuthFilter}. Progress and results are polled from
     * {@code GET /api/clubs/import/{runId}}, and the run's log downloaded from
     * {@code GET /api/clubs/import/{runId}/log}.
     */
    @SuppressWarnings("unchecked")
    private void handleClubImport(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> ids = readIds(body, "id", "ids");
            if (ids.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "id or ids is required"));
                return;
            }
            TaskService.ClubImportRun run = _taskService.submitClubImport(ids);
            if (run == null)
            {
                resp.setStatus(409);
                writeJson(resp, Map.of("error", "An import is already running"));
                return;
            }
            resp.setStatus(202);
            writeJson(resp, clubImportRunMap(run));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * GET /api/clubs/import/{runId} — progress and result of a club-scoped import run.
     * Returns 404 once the run has aged out of the retained history.
     */
    private void handleClubImportStatus(String runId, HttpServletResponse resp) throws IOException
    {
        TaskService.ClubImportRun run = _taskService.clubImportRun(runId);
        if (run == null)
        {
            resp.sendError(404);
            return;
        }
        writeJson(resp, clubImportRunMap(run));
    }

    /**
     * GET /api/clubs/import/{runId}/log — the run's captured log as a downloadable
     * text file. Requires authentication (the run log carries source URLs and internal
     * diagnostics). Returns 404 once the run has aged out of the retained history.
     */
    private void handleClubImportLog(String runId, HttpServletRequest req, HttpServletResponse resp)
        throws IOException
    {
        if (!isAuthenticated(req))
        {
            resp.sendError(HttpServletResponse.SC_UNAUTHORIZED);
            return;
        }
        TaskService.ClubImportRun run = _taskService.clubImportRun(runId);
        if (run == null)
        {
            resp.sendError(404);
            return;
        }
        StringBuilder text = new StringBuilder();
        text.append("Club import run ").append(run.id()).append('\n')
            .append("Clubs: ").append(String.join(", ", run.clubIds())).append('\n')
            .append("Importers: ").append(String.join(", ", run.importers())).append('\n')
            .append("Started: ").append(run.startedAt()).append('\n')
            .append("Finished: ").append(run.finishedAt() != null ? run.finishedAt() : "(running)").append('\n')
            .append("State: ").append(run.state()).append('\n');
        if (run.error() != null)
            text.append("Error: ").append(run.error()).append('\n');
        for (Map.Entry<String, Object> e : run.counts().entrySet())
        {
            text.append(e.getKey()).append(": ").append(e.getValue()).append('\n');
        }
        text.append('\n').append(run.log());

        resp.setContentType("text/plain; charset=UTF-8");
        resp.setHeader("Content-Disposition",
            "attachment; filename=\"club-import-" + run.id() + ".log\"");
        resp.getWriter().write(text.toString());
    }

    private static Map<String, Object> clubImportRunMap(TaskService.ClubImportRun run)
    {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("runId", run.id());
        m.put("state", run.state());
        m.put("phase", run.phase());
        m.put("running", run.running());
        m.put("clubIds", run.clubIds());
        m.put("importers", run.importers());
        m.put("startedAt", run.startedAt().toString());
        m.put("finishedAt", run.finishedAt() != null ? run.finishedAt().toString() : null);
        m.put("counts", run.counts());
        m.put("warnings", run.warnings());
        m.put("errors", run.errors());
        m.put("error", run.error());
        m.put("logUrl", "/api/clubs/import/" + run.id() + "/log");
        return m;
    }

    /**
     * POST /api/clubs/exclude — toggles the excluded flag on a club.
     * <p>
     * Reads a JSON body with {@code id} and {@code excluded}. Unlike boats/designs/races,
     * club exclusion is stored on the club record itself (not in {@code exclusions.json}) and
     * persisted via {@link org.mortbay.sailing.pf.store.DataStore#setClubExcluded}. Excluded
     * clubs are hidden from the data browser by default and their races are skipped during
     * RF and PF computation. Responds 400 if {@code id} is missing.
     */
    @SuppressWarnings("unchecked")
    private void handleSetClubExcluded(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> ids = readIds(body, "id", "ids");
            if (ids.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "id or ids is required"));
                return;
            }
            boolean excluded = Boolean.TRUE.equals(body.get("excluded"));
            for (String id : ids)
                store.setClubExcluded(id, excluded);
            writeJson(resp, Map.of("ok", true, "excluded", excluded, "count", ids.size()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/boats/merge — merges boats into one. Body: {@code {keepId, mergeIds, link}}.
     * With {@code link} (the boats are one boat renamed) their identities join the kept boat
     * unchanged, each keeping its results, and the most recently raced becomes current; they
     * must be of the same design. Without it (misspellings) each merged boat's names become
     * aliases of the kept identity and its results move to it. Returns the kept boat's ID,
     * which after a link may be another identity.
     */
    @SuppressWarnings("unchecked")
    private void handleMergeBoats(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String keepId = (String) body.get("keepId");
            List<String> mergeIds = (List<String>) body.get("mergeIds");
            boolean link = Boolean.TRUE.equals(body.get("link"));
            if (keepId == null || keepId.isBlank())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "keepId is required"));
                return;
            }
            if (mergeIds == null || mergeIds.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "mergeIds must be a non-empty list"));
                return;
            }
            if (mergeIds.contains(keepId))
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "keepId must not appear in mergeIds"));
                return;
            }
            if (store.boat(keepId) == null)
            {
                resp.setStatus(404);
                writeJson(resp, Map.of("error", "Keep boat not found: " + keepId));
                return;
            }
            for (String mergeId : mergeIds)
            {
                if (store.boat(mergeId) == null)
                {
                    resp.setStatus(404);
                    writeJson(resp, Map.of("error", "Merge boat not found: " + mergeId));
                    return;
                }
            }

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("ok", true);
            if (link)
            {
                Boat linked = store.linkBoats(keepId, mergeIds);
                result.put("linked", true);
                result.put("keptId", linked.id());
            }
            else
            {
                DataStore.MergeResult merged = store.mergeBoats(keepId, mergeIds);
                result.put("updatedRaces", merged.updatedRaces());
                result.put("updatedFinishers", merged.updatedFinishers());
                result.put("keptId", store.canonicalBoatId(keepId));
            }
            store.save();
            cache.refreshIndexes();
            writeJson(resp, result);
        }
        catch (IllegalArgumentException e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/designs/merge — merges two or more duplicate design records into one.
     * <p>
     * Reads a JSON body with {@code keepId} and {@code mergeIds}. Before merging, collects
     * the canonical name, normalised ID, and existing aliases of each merged-away design to
     * use as alias entries. Calls {@link org.mortbay.sailing.pf.store.DataStore#mergeDesigns}
     * to rewrite all boat {@code designId} references and delete the merged design records.
     * Saves the store, then appends design aliases to {@code aliases.yaml} via
     * {@link org.mortbay.sailing.pf.store.Aliases#appendDesignMergeAliases} and reloads
     * the alias seed. Returns {@code updatedBoats}, {@code updatedRaces}, and
     * {@code updatedFinishers} counts on success.
     */
    @SuppressWarnings("unchecked")
    private void handleMergeDesigns(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String keepId = (String) body.get("keepId");
            List<String> mergeIds = (List<String>) body.get("mergeIds");

            if (keepId == null || keepId.isBlank())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "keepId is required"));
                return;
            }
            if (mergeIds == null || mergeIds.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "mergeIds must be a non-empty list"));
                return;
            }
            if (mergeIds.contains(keepId))
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "keepId must not appear in mergeIds"));
                return;
            }

            Design keepDesign = store.designs().get(keepId);
            if (keepDesign == null)
            {
                resp.setStatus(404);
                writeJson(resp, Map.of("error", "Keep design not found: " + keepId));
                return;
            }

            // Collect alias names (canonical names + IDs of the merged-away designs) before merging
            List<String> aliasNames = new ArrayList<>();
            for (String mergeId : mergeIds)
            {
                var md = store.designs().get(mergeId);
                if (md == null)
                {
                    resp.setStatus(404);
                    writeJson(resp, Map.of("error", "Merge design not found: " + mergeId));
                    return;
                }
                aliasNames.add(md.canonicalName());
                aliasNames.add(mergeId); // normalised ID also becomes an alias
                aliasNames.addAll(md.aliases());
            }

            DataStore.DesignMergeResult result = store.mergeDesigns(keepId, mergeIds);
            store.save();

            cache.refreshIndexes();

            writeJson(resp, Map.of("ok", true,
                "updatedBoats", result.updatedBoats(),
                "updatedRaces", result.updatedRaces(),
                "updatedFinishers", result.updatedFinishers()));
        }
        catch (IllegalArgumentException e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/boats/edit — edits a boat's sail number, name, design, or club.
     * <p>
     * If the new sail number or name changes the normalised boat ID, the boat is re-keyed:
     * the old record is removed, a new one is created under the new ID, all race finisher
     * references are repointed, and an alias is created so future imports of the old
     * identity resolve to the new one.  Indexes are rebuilt after the edit.
     */
    @SuppressWarnings("unchecked")
    private void handleEditBoat(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String boatId = (String) body.get("boatId");
            String newSailNumber = (String) body.get("sailNumber");
            String newName = (String) body.get("name");
            String newDesignId = body.containsKey("designId") ? (String) body.get("designId") : null;
            // Optional: modified-from-design flag. Absent → unchanged (carried across a rename).
            Boolean newModified = body.containsKey("modified") ? Boolean.TRUE.equals(body.get("modified")) : null;

            if (boatId == null || boatId.isBlank())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "boatId is required"));
                return;
            }
            Boat boat = store.boat(boatId);
            if (boat == null)
            {
                resp.setStatus(404);
                writeJson(resp, Map.of("error", "Boat not found: " + boatId));
                return;
            }

            // Apply edits — use existing values where not provided
            String sail = (newSailNumber != null && !newSailNumber.isBlank()) ? newSailNumber.trim() : boat.sailNumber();
            String name = (newName != null && !newName.isBlank()) ? newName.trim() : boat.name();
            String designId = body.containsKey("designId") ? (newDesignId != null && !newDesignId.isBlank() ? newDesignId.trim() : null) : boat.designId();
            // A "… Modified" design chosen for the boat becomes its base design, ticked modified
            String baseDesignId = store.baseOfModifiedDesign(designId);
            if (baseDesignId != null)
            {
                designId = baseDesignId;
                newModified = true;
            }

            // Resolve clubIds — accept either a `clubIds` array or the legacy single `clubId`.
            boolean clubIdsTouched = body.containsKey("clubIds") || body.containsKey("clubId");
            List<String> clubIds;
            if (body.containsKey("clubIds"))
            {
                Object raw = body.get("clubIds");
                List<String> tmp = new ArrayList<>();
                if (raw instanceof List<?> list)
                {
                    for (Object o : list)
                    {
                        if (o == null)
                            continue;
                        String s = o.toString().trim();
                        if (!s.isEmpty() && !tmp.contains(s))
                            tmp.add(s);
                    }
                }
                clubIds = List.copyOf(tmp);
            }
            else if (body.containsKey("clubId"))
            {
                String singleClubId = (String)body.get("clubId");
                clubIds = (singleClubId != null && !singleClubId.isBlank())
                    ? List.of(singleClubId.trim())
                    : List.of();
            }
            else
            {
                clubIds = boat.clubIds();
            }

            List<Link> links = body.containsKey("links") ? parseLinks(body.get("links"), boat.links()) : boat.links();

            // Sail number and name are the edited identity's; design and links the boat's
            Design newDesign = designId != null ? store.designs().get(designId) : null;
            String newIdentityId = IdGenerator.generateBoatId(sail, name, newDesign);
            Boat holder = store.boat(newIdentityId);
            if (holder != null && !store.canonicalBoatId(newIdentityId).equals(store.canonicalBoatId(boatId)))
            {
                resp.setStatus(409);
                writeJson(resp, Map.of("error", "A boat with ID " + newIdentityId + " already exists. Merge first, then edit."));
                return;
            }

            boolean wasModified = boat.modified();
            boolean modified = newModified != null ? newModified : wasModified;

            Boat current = boat;
            if (!Objects.equals(designId, boat.designId()))
                current = store.setBoatDesign(current.id(), designId);
            if (!sail.equals(current.sailNumber()) || !name.equals(current.name()))
                current = store.renameIdentity(current.id(), sail, name);
            if (clubIdsTouched)
            {
                List<String> chosen = clubIds;
                current = current.updateIdentity(i -> i.withCuratedClubIds(chosen));
            }
            current = current.withLinks(links).withModified(modified)
                .withLastUpdated(java.time.Instant.now()).withLoadedAt(null);
            store.putBoat(current);

            store.save();
            cache.refreshIndexes();

            boolean idChanged = !current.id().equals(boatId);
            writeJson(resp, Map.of("ok", true, "newBoatId", current.id(),
                "idChanged", idChanged, "modifiedChanged", modified != wasModified));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/designs/edit — edits a design's id and/or canonical name.
     * <p>
     * Accepts JSON with {@code designId} (current id), optional {@code newId} (raw or
     * pre-normalised — passed through {@code IdGenerator.normaliseDesignName}), and optional
     * {@code canonicalName}. When the id changes, delegates the boat-id regeneration and
     * race-finisher repointing to {@link org.mortbay.sailing.pf.store.DataStore#mergeDesigns}
     * (with the renamed design pre-created as the keep target) and writes a design alias
     * entry in {@code aliases.yaml} so future imports of the old id or canonical name
     * resolve to the renamed design. When only the canonical name changes, updates the
     * design record in place. Responds 409 on an id collision, 404 if the design is
     * unknown, 400 for validation errors.
     */
    @SuppressWarnings("unchecked")
    private void handleEditDesign(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String oldId = (String) body.get("designId");
            String newIdRaw = (String) body.get("newId");
            String newCanonicalNameRaw = (String) body.get("canonicalName");
            // Optional: explicit override of the noSpinnaker flag. Absent → unchanged.
            Boolean newNoSpinnaker = body.containsKey("noSpinnaker")
                ? Boolean.TRUE.equals(body.get("noSpinnaker")) : null;
            Boolean newOneDesign = body.containsKey("oneDesign")
                ? Boolean.TRUE.equals(body.get("oneDesign")) : null;
            // Optional: manual design year; blank/null clears it. Absent → unchanged.
            boolean yearGiven = body.containsKey("designYear");
            Integer newYear = yearGiven ? parseDesignYear(body.get("designYear")) : null;

            if (oldId == null || oldId.isBlank())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "designId is required"));
                return;
            }
            Design old = store.designs().get(oldId);
            if (old == null)
            {
                resp.setStatus(404);
                writeJson(resp, Map.of("error", "Design not found: " + oldId));
                return;
            }

            String newName = (newCanonicalNameRaw != null && !newCanonicalNameRaw.isBlank())
                ? newCanonicalNameRaw.trim() : old.canonicalName();
            // Normalise whichever id-source is provided; id field wins, else derive from name.
            String newIdSource = (newIdRaw != null && !newIdRaw.isBlank()) ? newIdRaw.trim() : newName;
            String newId = IdGenerator.normaliseDesignName(newIdSource);
            if (newId.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "newId must be non-empty after normalisation"));
                return;
            }

            boolean idChanged   = !newId.equalsIgnoreCase(oldId);
            // Case counts: fixing "Ilc" to "ILC" is an edit (the old spelling is not kept as an alias)
            boolean nameChanged = !newName.equals(old.canonicalName());
            boolean noSpinChanged = newNoSpinnaker != null && newNoSpinnaker != old.noSpinnaker();
            boolean oneDesignChanged = newOneDesign != null && newOneDesign != store.isDesignOneDesign(oldId);
            boolean yearChanged = yearGiven && !Objects.equals(newYear, store.designYearOverride(oldId));
            List<Link> links = body.containsKey("links") ? parseLinks(body.get("links"), old.links()) : old.links();
            boolean linksChanged = !links.equals(old.links());
            if (!idChanged && !nameChanged && !noSpinChanged && !oneDesignChanged && !yearChanged && !linksChanged)
            {
                writeJson(resp, Map.of("ok", true, "noop", true, "newDesignId", oldId));
                return;
            }
            if (idChanged && store.designs().containsKey(newId))
            {
                resp.setStatus(409);
                writeJson(resp, Map.of("error",
                    "Design '" + newId + "' already exists — merge first, then edit."));
                return;
            }

            // Build the renamed design: start from old's aliases, fold the old canonical name
            // in if it differs from the new, and drop any entry equal to the new name.
            List<String> aliases = new ArrayList<>();
            for (String a : old.aliases())
                if (a != null && !a.equalsIgnoreCase(newName) && !aliases.contains(a))
                    aliases.add(a);
            if (idChanged || !old.canonicalName().equalsIgnoreCase(newName))
                if (!aliases.contains(old.canonicalName()))
                    aliases.add(old.canonicalName());

            int updatedBoats = 0, updatedRaces = 0, updatedFinishers = 0;

            if (idChanged)
            {
                // Pre-create the renamed design at the new id, then let mergeDesigns move
                // all boats and delete the old design record.
                // The record moves with its flags, year and links
                Design renamed = old.withId(newId).withCanonicalName(newName).withAliases(aliases)
                    .withLinks(links).withLastUpdated(java.time.Instant.now()).withLoadedAt(null);
                store.putDesign(renamed);

                DataStore.DesignMergeResult r = store.mergeDesigns(newId, List.of(oldId));
                updatedBoats     = r.updatedBoats();
                updatedRaces     = r.updatedRaces();
                updatedFinishers = r.updatedFinishers();

            }
            else
            {
                // Id unchanged — swap the canonical name and add the old name as an alias,
                // and/or replace the links. Other edits (flags, year) leave the record alone.
                boolean renamedName = !old.canonicalName().equals(newName);
                if (renamedName || linksChanged)
                    store.putDesign(old.withCanonicalName(newName).withAliases(aliases).withLinks(links)
                        .withLastUpdated(java.time.Instant.now()).withLoadedAt(null));
            }

            // Flags and year are the design record's (moved with it on a rename)
            if (noSpinChanged)
                store.setDesignNoSpinnaker(newId, newNoSpinnaker);
            boolean oneDesign = newOneDesign != null ? newOneDesign : store.isDesignOneDesign(newId);
            if (oneDesign != store.isDesignOneDesign(newId))
                store.setDesignOneDesign(newId, oneDesign);
            Integer year = yearGiven ? newYear : store.designYearOverride(newId);
            if (!Objects.equals(year, store.designYearOverride(newId)))
                store.setDesignYear(newId, year);

            store.save();
            if (cache != null)
                cache.refreshIndexes();

            writeJson(resp, Map.ofEntries(Map.entry("ok", true), Map.entry("newDesignId", newId),
                Map.entry("idChanged", idChanged), Map.entry("nameChanged", nameChanged),
                Map.entry("noSpinChanged", noSpinChanged),
                Map.entry("oneDesignChanged", oneDesignChanged),
                Map.entry("yearChanged", yearChanged),
                Map.entry("linksChanged", linksChanged),
                Map.entry("updatedBoats", updatedBoats),
                Map.entry("updatedRaces", updatedRaces),
                Map.entry("updatedFinishers", updatedFinishers)));
        }
        catch (IllegalArgumentException e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * POST /api/boats/merge-request, /api/designs/merge-request, /api/boats/edit-request,
     * /api/designs/edit-request, /api/{boats,designs,series,races}/dubious-request
     * — records a user request to a log file in {@code pf-data/log/} for later admin review.
     * These endpoints are open to unauthenticated (read-only) users.
     */
    @SuppressWarnings("unchecked")
    private void handleUserRequest(String path, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            String type = path.replaceAll("^/", "").replace('/', '-'); // e.g. "boats-merge-request"
            Path logDir = store.dataRoot().resolve("log");
            java.nio.file.Files.createDirectories(logDir);
            Path logFile = logDir.resolve("user-requests.log");
            String timestamp = java.time.Instant.now().toString();
            String line = timestamp + " " + type + " " + MAPPER.writeValueAsString(body) + "\n";
            java.nio.file.Files.writeString(logFile, line,
                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
            writeJson(resp, Map.of("ok", true, "message", "Request recorded for admin review"));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * GET /api/user-requests/count — returns the number of lines in the user-requests log file.
     * The log is appended by {@link #handleUserRequest} and lives at {@code pf-data/log/user-requests.log}.
     * Returns {@code {count: 0}} when the file does not yet exist.
     */
    private void handleUserRequestsCount(HttpServletResponse resp) throws IOException
    {
        Path logFile = store.dataRoot().resolve("log").resolve("user-requests.log");
        long count = 0;
        if (java.nio.file.Files.exists(logFile))
        {
            try (var lines = java.nio.file.Files.lines(logFile))
            {
                count = lines.count();
            }
        }
        writeJson(resp, Map.of("count", count));
    }

    /**
     * GET /api/user-requests — for authenticated users, returns the log lines plus their
     * current tick state ({@code {authenticated:true, count, entries:[{line,ticked},...]}}).
     * Unauthenticated users only receive {@code {authenticated:false, count}}.
     */
    private void handleUserRequests(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        List<String> lines = _taskService.readUserRequestsLog();
        if (!isAuthenticated(req))
        {
            writeJson(resp, Map.of("authenticated", false, "count", lines.size()));
            return;
        }
        Set<String> ticked = _taskService.getTickedUserRequests();
        List<Map<String, Object>> entries = new ArrayList<>(lines.size());
        for (String line : lines)
        {
            entries.add(Map.of("line", line, "ticked", ticked.contains(line)));
        }
        writeJson(resp, Map.of("authenticated", true, "count", lines.size(), "entries", entries));
    }

    /**
     * POST /api/user-requests/tick — marks or unmarks a log line for removal on the next
     * {@code save-database} run. Body: {@code {line, ticked}}. Authentication is enforced by
     * {@link WriteAuthFilter}.
     */
    @SuppressWarnings("unchecked")
    private void handleUserRequestTick(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            Object lineObj = body.get("line");
            if (!(lineObj instanceof String line) || line.isEmpty())
            {
                resp.setStatus(400);
                writeJson(resp, Map.of("error", "line is required"));
                return;
            }
            boolean ticked = Boolean.TRUE.equals(body.get("ticked"));
            _taskService.setUserRequestTicked(line, ticked);
            writeJson(resp, Map.of("ok", true, "ticked", ticked));
        }
        catch (Exception e)
        {
            resp.setStatus(500);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /**
     * GET /api/comparison/candidates — returns candidate boats and designs for the PF comparison chart.
     * <p>
     * Accepts optional {@code boatQ} / {@code designQ} text filters and a comma-separated
     * {@code boatIds} list of already-selected boats. When selected boats are provided and
     * {@code allAvailable} is not {@code true}, the boat list is narrowed to boats that have
     * co-raced (in any division) with <em>all</em> currently selected boats; the design list is
     * similarly restricted to designs represented among those co-racers. Excluded boats and
     * designs are always omitted. Results are capped at 100 boats and 100 designs.
     */
    /** The date of the boat's last race, under any identity, or null if it has none. */
    private LocalDate lastRaced(BoatDerived bd)
    {
        LocalDate last = null;
        for (String raceId : bd.raceIds())
        {
            Race race = store.races().get(raceId);
            if (race != null && race.date() != null && (last == null || race.date().isAfter(last)))
                last = race.date();
        }
        return last;
    }

    private void handleComparisonCandidates(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String boatQ  = req.getParameter("boatQ");
        String designQ = req.getParameter("designQ");
        String lowerBoat   = boatQ   != null && !boatQ.isBlank()   ? boatQ.toLowerCase()   : null;
        String lowerDesign = designQ != null && !designQ.isBlank() ? designQ.toLowerCase() : null;
        boolean allAvailable = "true".equals(req.getParameter("allAvailable"));

        String boatIdsParam = req.getParameter("boatIds");
        List<String> selectedBoatIds = (boatIdsParam != null && !boatIdsParam.isBlank())
            ? Arrays.asList(boatIdsParam.split(","))
            : List.of();

        // Intersect co-racer sets to find boats that have raced with ALL selected boats
        Set<String> validBoatIds = null;
        if (!allAvailable && !selectedBoatIds.isEmpty())
        {
            for (String cId : selectedBoatIds)
            {
                BoatDerived cbd = cache.boatDerived().get(cId.trim());
                if (cbd == null) continue;
                Set<String> coRacers = new HashSet<>();
                for (String rId : cbd.raceIds())
                {
                    var race = store.races().get(rId);
                    if (race == null || race.divisions() == null) continue;
                    for (var div : race.divisions())
                        for (var f : div.finishers())
                            coRacers.add(f.boatId());
                }
                if (validBoatIds == null)
                    validBoatIds = new HashSet<>(coRacers);
                else
                    validBoatIds.retainAll(coRacers);
            }
        }

        final Set<String> finalValidBoatIds = validBoatIds;
        final Set<String> selectedSet = new HashSet<>(selectedBoatIds);

        List<Map<String, Object>> boats = cache.boatDerived().values().stream()
            .filter(bd -> !store.isBoatExcluded(bd.boat().id())
                && (bd.boat().designId() == null || !store.isDesignExcluded(bd.boat().designId())))
            .filter(bd -> !selectedSet.contains(bd.boat().id()))
            .filter(bd -> finalValidBoatIds == null || finalValidBoatIds.contains(bd.boat().id()))
            .filter(bd -> lowerBoat == null
                || bd.boat().id().toLowerCase().contains(lowerBoat)
                || bd.boat().name().toLowerCase().contains(lowerBoat)
                || (bd.boat().sailNumber() != null && bd.boat().sailNumber().toLowerCase().contains(lowerBoat)))
            .sorted(Comparator.comparing(bd -> bd.boat().name(), Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER)))
            .limit(100)
            .map(bd ->
            {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("id",         bd.boat().id());
                m.put("name",       bd.boat().name());
                m.put("sailNumber", bd.boat().sailNumber());
                m.put("designId",   bd.boat().designId());
                Design design = bd.boat().designId() != null ? store.designs().get(bd.boat().designId()) : null;
                m.put("designName", design != null ? design.canonicalName() : bd.boat().designId());
                m.put("designFlags", designFlags(bd.boat().designId(), bd.boat().id()));
                LocalDate lastRaced = lastRaced(bd);
                m.put("lastRaced", lastRaced != null ? lastRaced.toString() : null);
                return m;
            })
            .collect(Collectors.toList());

        // Design candidates: if filtered, only designs whose boats appear in validBoatIds
        Set<String> validDesignIds = null;
        if (!allAvailable && finalValidBoatIds != null)
        {
            validDesignIds = new HashSet<>();
            for (String bId : finalValidBoatIds)
            {
                BoatDerived bd = cache.boatDerived().get(bId);
                if (bd != null && bd.boat().designId() != null)
                    validDesignIds.add(bd.boat().designId());
            }
        }
        final Set<String> finalValidDesignIds = validDesignIds;

        List<Map<String, Object>> designs = cache.designDerived().values().stream()
            .filter(dd -> !store.isDesignExcluded(dd.design().id()))
            .filter(dd -> finalValidDesignIds == null || finalValidDesignIds.contains(dd.design().id()))
            .filter(dd -> lowerDesign == null
                || dd.design().id().toLowerCase().contains(lowerDesign)
                || dd.design().canonicalName().toLowerCase().contains(lowerDesign))
            .sorted(Comparator.comparing(dd -> dd.design().canonicalName(), Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER)))
            .limit(100)
            .map(dd ->
            {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("id",            dd.design().id());
                m.put("canonicalName", dd.design().canonicalName());
                m.put("flags",         designFlags(dd.design().id(), null));
                return m;
            })
            .collect(Collectors.toList());

        writeJson(resp, Map.of("boats", boats, "designs", designs));
    }

    /**
     * GET /api/comparison/chart — returns RF and PF data for the multi-boat comparison chart.
     * <p>
     * Accepts comma-separated {@code boatIds} and {@code designIds}. For each boat returns its
     * spin/nonSpin RF and PF factors plus a chronological list of per-race residual points
     * (back-calculated factor, date, race/series name, division, variant, weight) derived from
     * the last PF run. For each design returns its spin/nonSpin RF. Used to render the
     * performance-over-time scatter chart in the analysis panel.
     */
    private void handleComparisonChart(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        // Design comparison: whether a design's modified boats are among its members
        boolean includeModified = "true".equals(req.getParameter("includeModified"));
        String boatIdsParam   = req.getParameter("boatIds");
        String designIdsParam = req.getParameter("designIds");
        List<String> boatIds   = (boatIdsParam   != null && !boatIdsParam.isBlank())
            ? Arrays.asList(boatIdsParam.split(","))   : List.of();
        List<String> designIds = (designIdsParam != null && !designIdsParam.isBlank())
            ? Arrays.asList(designIdsParam.split(",")) : List.of();

        List<Map<String, Object>> boatData = new ArrayList<>();
        for (String rawId : boatIds)
        {
            String boatId = rawId.trim();
            if (boatId.isEmpty()) continue;
            BoatDerived bd = cache.boatDerived().get(boatId);
            if (bd == null) continue;

            String designId = bd.boat().designId();
            Design design = designId != null ? store.designs().get(designId) : null;
            Map<String, Object> bm = new LinkedHashMap<>();
            bm.put("id",         boatId);
            bm.put("name",       bd.boat().name());
            bm.put("sailNumber", bd.boat().sailNumber());
            bm.put("designId", designId);
            bm.put("designName", design != null ? design.canonicalName() : null);
            bm.put("designFlags", designFlags(designId, boatId));

            ReferenceFactors rf = bd.referenceFactors();
            bm.put("rfSpin",    rf != null ? factorMap(rf.spin())    : null);
            bm.put("rfNonSpin", rf != null ? factorMap(rf.nonSpin()) : null);

            BoatPf pf = bd.pf();
            bm.put("pfSpin",      pf != null ? factorMap(pf.spin())      : null);
            bm.put("pfNonSpin",   pf != null ? factorMap(pf.nonSpin())   : null);
            bm.put("pfTwoHanded", pf != null ? factorMap(pf.twoHanded()) : null);

            List<EntryResidual> residuals = cache.residualsByBoatId().get(boatId);
            List<Map<String, Object>> entries = new ArrayList<>();
            if (residuals != null && pf != null)
            {
                for (EntryResidual r : residuals)
                {
                    Factor pfVariant = r.twoHanded() ? pf.twoHanded()
                        : r.nonSpinnaker() ? pf.nonSpin() : pf.spin();
                    if (pfVariant == null || Double.isNaN(pfVariant.value())) continue;
                    double backCalcFactor = pfVariant.value() * Math.exp(-r.residual());
                    // Look up race name and series name for hover text
                    Race race = store.races().get(r.raceId());
                    String raceName = raceName(race);
                    String seriesName = null;
                    String seriesId   = null;
                    if (race != null && race.seriesIds() != null && !race.seriesIds().isEmpty())
                    {
                        seriesId = race.seriesIds().getFirst();
                        var club = store.clubs().get(race.clubId());
                        if (club != null && club.series() != null)
                            for (var s : club.series())
                                if (seriesId.equals(s.id())) { seriesName = s.name(); break; }
                        if (seriesName == null) seriesName = seriesId;
                    }
                    Map<String, Object> em = new LinkedHashMap<>();
                    em.put("date",           r.raceDate().toString());
                    em.put("raceId",         r.raceId());
                    em.put("raceName",       raceName);
                    em.put("seriesName",     seriesName);
                    em.put("seriesId",       seriesId);
                    em.put("division",       r.divisionName());
                    em.put("backCalcFactor", backCalcFactor);
                    em.put("nonSpinnaker",   r.nonSpinnaker());
                    em.put("twoHanded",      r.twoHanded());
                    em.put("weight",         r.weight());
                    entries.add(em);
                }
            }
            bm.put("entries", entries);
            boatData.add(bm);
        }

        List<Map<String, Object>> designData = new ArrayList<>();
        for (String rawId : designIds)
        {
            String designId = rawId.trim();
            if (designId.isEmpty()) continue;
            DesignDerived dd = cache.designDerived().get(designId);
            if (dd == null) continue;

            Map<String, Object> dm = new LinkedHashMap<>();
            dm.put("id",            designId);
            dm.put("canonicalName", dd.design().canonicalName());
            dm.put("flags",         designFlags(designId, null));
            ReferenceFactors rf = dd.referenceFactors();
            dm.put("rfSpin",    rf != null ? factorMap(rf.spin())    : null);
            dm.put("rfNonSpin", rf != null ? factorMap(rf.nonSpin()) : null);

            // Build per-design back-calc entries by unioning member-boat residuals.
            // Each entry anchors the residual to the design's RF for the variant, so the
            // scatter dots are comparable against the design's RF horizontal line.
            List<Map<String, Object>> entries = new ArrayList<>();
            if (rf != null && dd.boatIds() != null)
            {
                for (String memberId : designMembers(dd, includeModified))
                {
                    List<EntryResidual> residuals = cache.residualsByBoatId().get(memberId);
                    if (residuals == null) continue;
                    BoatDerived memberBd = cache.boatDerived().get(memberId);
                    String memberName = memberBd != null ? memberBd.boat().name() : memberId;
                    String memberSail = memberBd != null ? memberBd.boat().sailNumber() : null;
                    for (EntryResidual r : residuals)
                    {
                        // Designs have no two-handed RF; skip two-handed entries rather than
                        // anchor against a mismatched variant.
                        if (r.twoHanded()) continue;
                        Factor rfVariant = r.nonSpinnaker() ? rf.nonSpin() : rf.spin();
                        if (rfVariant == null || Double.isNaN(rfVariant.value())) continue;
                        double backCalcFactor = rfVariant.value() * Math.exp(-r.residual());
                        Race race = store.races().get(r.raceId());
                        String raceName = raceName(race);
                        String seriesName = null, seriesId = null;
                        if (race != null && race.seriesIds() != null && !race.seriesIds().isEmpty())
                        {
                            seriesId = race.seriesIds().getFirst();
                            var club = store.clubs().get(race.clubId());
                            if (club != null && club.series() != null)
                                for (var s : club.series())
                                    if (seriesId.equals(s.id())) { seriesName = s.name(); break; }
                            if (seriesName == null) seriesName = seriesId;
                        }
                        Map<String, Object> em = new LinkedHashMap<>();
                        em.put("date",           r.raceDate().toString());
                        em.put("raceId",         r.raceId());
                        em.put("raceName",       raceName);
                        em.put("seriesName",     seriesName);
                        em.put("seriesId",       seriesId);
                        em.put("division",       r.divisionName());
                        em.put("backCalcFactor", backCalcFactor);
                        em.put("nonSpinnaker",   r.nonSpinnaker());
                        em.put("twoHanded",      r.twoHanded());
                        em.put("weight",         r.weight());
                        em.put("boatId",         memberId);
                        em.put("boatName",       memberName);
                        em.put("boatSailNumber", memberSail);
                        entries.add(em);
                    }
                }
            }
            dm.put("entries", entries);
            designData.add(dm);
        }

        writeJson(resp, Map.of("boats", boatData, "designs", designData));
    }

    /**
     * GET /api/comparison/division — returns elapsed and corrected times for a single race division.
     * <p>
     * Required query params: {@code raceId} and {@code divisionName} (empty string matches
     * legacy null-named divisions; the special sentinel {@code __all__} aggregates finishers
     * from every division of the race). For each finisher with a recorded elapsed time, emits the
     * elapsed seconds, applicable variant (spin/nonSpin), PF and RF values and weights, and
     * PF/RF corrected times. Finishers are sorted by PF value ascending (nulls last). Also
     * returns race metadata (date, series name) and the division's overall variant (spin, nonSpin,
     * or mixed). Used to render the division bar chart in the races tab.
     */
    private void handleComparisonDivision(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String raceId      = req.getParameter("raceId");
        String divisionName = req.getParameter("divisionName");
        if (raceId == null || divisionName == null) { resp.sendError(400); return; }

        Race race = store.races().get(raceId);
        if (race == null) { resp.sendError(404); return; }

        // Special "__all__" sentinel: aggregate finishers across every division.
        boolean allDivisions = "__all__".equals(divisionName);
        // Empty string is a sentinel for a null-named division (legacy imported data)
        boolean matchNull = divisionName.isEmpty();

        List<Division> selectedDivisions;
        if (allDivisions)
        {
            selectedDivisions = race.divisions() == null ? List.of() : race.divisions();
        }
        else
        {
            Division single = race.divisions() == null ? null
                : race.divisions().stream()
                .filter(d -> matchNull ? (d.name() == null || d.name().isBlank())
                    : divisionName.equals(d.name()))
                .findFirst().orElse(null);
            if (single == null)
            {
                resp.sendError(404);
                return;
            }
            selectedDivisions = List.of(single);
        }

        // Per-division reference times (T₀) for BCF — back-calc factor per finisher,
        // referenceTime / elapsed. Look up from the analysis cache once per request.
        var rd = cache.raceDerived().get(raceId);
        Map<String, Double> refSecsByDivName = new java.util.HashMap<>();
        if (rd != null && rd.divisionPfs() != null)
        {
            for (DivisionPf dpf : rd.divisionPfs())
            {
                if (dpf.referenceTimeNanos() > 0)
                    refSecsByDivName.put(dpf.divisionName(),
                        dpf.referenceTimeNanos() / 1_000_000_000.0);
            }
        }

        int totalFinishers = 0;
        List<Map<String, Object>> finishers = new ArrayList<>();
        Set<String> variantsUsed = new java.util.LinkedHashSet<>();
        for (Division div : selectedDivisions)
        {
            if (div.finishers() == null)
                continue;
            totalFinishers += div.finishers().size();
            Double refSec = refSecsByDivName.get(div.name());
            for (var f : div.finishers())
            {
                BoatDerived bd = derivedFor(f);
                if (bd == null || f.elapsedTime() == null)
                    continue;

                ReferenceFactors rf = bd.referenceFactors();
                BoatPf pf = bd.pf();

                String fVariant = finisherVariant(race, div, f);
                variantsUsed.add(fVariant);

                Factor pfFactor = selectVariantFactor(pf, rf, fVariant, true);
                Factor rfFactor = selectVariantFactor(pf, rf, fVariant, false);

                double elapsedSec = f.elapsedTime().toSeconds();
                Double pfVal = pfFactor != null && !Double.isNaN(pfFactor.value()) ? pfFactor.value() : null;
                Double rfVal = rfFactor != null && !Double.isNaN(rfFactor.value()) ? rfFactor.value() : null;

                Map<String, Object> fm = new LinkedHashMap<>();
                fm.put("boatId", f.boatId());
                fm.put("name", enteredAs(f).name());
                fm.put("sailNumber", enteredAs(f).sailNumber());
                fm.put("division", div.name());
                fm.put("elapsed", elapsedSec);
                fm.put("variant", fVariant);
                // The spinnaker flag the entry was imported with, when the series type,
                // division name or design overrides it
                if (enteredDiffers(fVariant, f))
                    fm.put("enteredVariant", f.nonSpinnaker() ? "nonSpin" : "spin");
                fm.put("countedIn", finisherCountedIn(race, div, f));
                fm.put("pf", pfVal);
                fm.put("rf", rfVal);
                fm.put("pfWeight", pfFactor != null ? pfFactor.weight() : null);
                fm.put("rfWeight", rfFactor != null ? rfFactor.weight() : null);
                fm.put("pfCorrected", pfVal != null && pfVal > 0 ? elapsedSec * pfVal : null);
                fm.put("rfCorrected", rfVal != null && rfVal > 0 ? elapsedSec * rfVal : null);
                fm.put("bcf", refSec != null && refSec > 0 && elapsedSec > 0 ? refSec / elapsedSec : null);
                finishers.add(fm);
            }
        }
        String divisionVariant = variantsUsed.size() == 1 ? variantsUsed.iterator().next() : "mixed";
        long overridden = finishers.stream().filter(m -> m.containsKey("enteredVariant")).count();

        // Sort by PF value ascending (nulls last)
        finishers.sort(Comparator.comparing(
            m -> (Double) m.get("pf"), Comparator.nullsFirst(Comparator.naturalOrder())));

        // Race metadata
        String seriesName = null;
        if (race.seriesIds() != null && !race.seriesIds().isEmpty())
        {
            String firstSeriesId = race.seriesIds().getFirst();
            var club = store.clubs().get(race.clubId());
            if (club != null && club.series() != null)
                for (var s : club.series())
                    if (firstSeriesId.equals(s.id())) { seriesName = s.name(); break; }
            if (seriesName == null) seriesName = firstSeriesId;
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("raceId",      raceId);
        result.put("raceName",    raceName(race));
        result.put("seriesName",  seriesName);
        result.put("date",        race.date() != null ? race.date().toString() : null);
        result.put("divisionName",    divisionName);
        result.put("divisionVariant", divisionVariant);
        result.put("overriddenEntries", overridden);
        result.put("totalFinishers",  totalFinishers);
        result.put("sameRaceAs",      cache.duplicates().sameRaceAs(raceId).stream()
            .map(id ->
            {
                Map<String, Object> m = new LinkedHashMap<>();   // raceName may be null
                m.put("raceId", id);
                m.put("raceName", raceName(store.races().get(id)));
                return m;
            }).toList());
        result.put("finishers",       finishers);
        writeJson(resp, result);
    }

    /**
     * GET /api/comparison/race-boats — returns one row per unique boat across all divisions
     * of a race, with the PF/RF factors for the variant the boat actually raced in. Used by
     * the handicap calculator on the data browser races tab.
     */
    private void handleComparisonRaceBoats(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String raceId = req.getParameter("raceId");
        if (raceId == null || raceId.isBlank())
        {
            resp.sendError(400);
            return;
        }

        Race race = store.races().get(raceId);
        if (race == null)
        {
            resp.sendError(404);
            return;
        }

        Map<String, Map<String, Object>> byBoat = new LinkedHashMap<>();
        if (race.divisions() != null)
        {
            for (var div : race.divisions())
            {
                if (div.finishers() == null)
                    continue;
                for (var f : div.finishers())
                {
                    if (f.boatId() == null || byBoat.containsKey(f.boatId()))
                        continue;
                    BoatDerived bd = derivedFor(f);
                    if (bd == null)
                        continue;

                    String fVariant = finisherVariant(race, div, f);
                    ReferenceFactors rf = bd.referenceFactors();
                    BoatPf pf = bd.pf();
                    Factor pfFactor = selectVariantFactor(pf, rf, fVariant, true);
                    Factor rfFactor = selectVariantFactor(pf, rf, fVariant, false);
                    Double pfVal = pfFactor != null && !Double.isNaN(pfFactor.value()) ? pfFactor.value() : null;
                    Double rfVal = rfFactor != null && !Double.isNaN(rfFactor.value()) ? rfFactor.value() : null;
                    Double pfWeight = pfFactor != null && !Double.isNaN(pfFactor.weight()) ? pfFactor.weight() : null;
                    Double rfWeight = rfFactor != null && !Double.isNaN(rfFactor.weight()) ? rfFactor.weight() : null;
                    if (pfVal == null)
                        continue;

                    String designId = bd.boat().designId();
                    Design design = designId != null ? store.designs().get(designId) : null;
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("id", f.boatId());
                    row.put("name", enteredAs(f).name());
                    row.put("sailNumber", enteredAs(f).sailNumber());
                    row.put("designId", designId);
                    row.put("designName", design != null ? design.canonicalName() : null);
                    row.put("designFlags", designFlags(designId, f.boatId()));
                    row.put("variant", fVariant);
                    row.put("pf", pfVal);
                    row.put("pfWeight", pfWeight);
                    row.put("rf", rfVal);
                    row.put("rfWeight", rfWeight);
                    row.put("division", div.name());
                    byBoat.put(f.boatId(), row);
                }
            }
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("raceId", raceId);
        result.put("raceName", raceName(race));
        result.put("boats", new ArrayList<>(byBoat.values()));
        writeJson(resp, result);
    }

    /**
     * Determines the handicap variant for a finisher: "twoHanded", "nonSpin", or "spin" —
     * decided by {@link EntryVariant#of}, or across the copies of a duplicate race
     * ({@link DuplicateRaces#variant}), as in PfOptimiser.
     */
    private String finisherVariant(Race race, Division div, Finisher f)
    {
        return cache.duplicates().variant(store, race, divisionIndex(race, div), div, f).code();
    }

    /**
     * True if a finisher's spinnaker flag as imported disagrees with the variant it is
     * analysed as (spin or non-spin; two-handed is decided separately).
     */
    private static boolean enteredDiffers(String variant, Finisher f)
    {
        return ("spin".equals(variant) && f.nonSpinnaker()) || ("nonSpin".equals(variant) && !f.nonSpinnaker());
    }

    /** The race in which this finisher's result counts, if it is a reference-only copy; else null. */
    private String finisherCountedIn(Race race, Division div, Finisher f)
    {
        return cache.duplicates().countedIn(race.id(), divisionIndex(race, div), f.boatId());
    }

    private static int divisionIndex(Race race, Division div)
    {
        List<Division> divisions = race.divisions();
        for (int i = 0; i < divisions.size(); i++)
        {
            if (divisions.get(i) == div)
                return i;
        }
        return divisions.indexOf(div);
    }

    private static Factor selectVariantFactor(BoatPf pf, ReferenceFactors rf, String variant, boolean usePf)
    {
        if (usePf)
        {
            if (pf == null)
                return null;
            return switch (variant)
            {
                case "twoHanded" -> pf.twoHanded();
                case "nonSpin" -> pf.nonSpin();
                default -> pf.spin();
            };
        }
        else
        {
            if (rf == null)
                return null;
            return switch (variant)
            {
                case "nonSpin" -> rf.nonSpin();
                default -> rf.spin();  // no two-handed RF
            };
        }
    }

    private Map<String, Object> factorMap(Factor f)
    {
        if (f == null)
            return null;
        if (Double.isNaN(f.value()) || Double.isNaN(f.weight()))
            return null;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("value",  f.value());
        m.put("weight", f.weight());
        return m;
    }

    private Map<String, Object> factorMap(Factor f, int generation)
    {
        if (f == null)
            return null;
        if (Double.isNaN(f.value()) || Double.isNaN(f.weight()))
            return null;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("value",      f.value());
        m.put("weight",     f.weight());
        m.put("generation", generation);
        return m;
    }

    /**
     * GET /api/designs[/{id}] — design listing or single-design detail.
     * <p>
     * <b>List</b>: supports pagination, free-text search ({@code q} matches id or canonicalName),
     * {@code showExcluded} flag, and sort by {@code canonicalName}, {@code spinRef}, or
     * {@code boats} (number of boats assigned to the design). Each row includes the design's spin
     * RF from the cache, boat count, and excluded status. The {@code excludeNulls} flag removes
     * rows where the sort column is null.
     * <p>
     * <b>Detail</b>: returns the raw {@link org.mortbay.sailing.pf.data.Design} record; 404 if
     * not found.
     */
    private void handleDesigns(String sub, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if (sub.isEmpty() || "/".equals(sub))
        {
            int page = parseIntParam(req, "page", 0);
            int size = parseIntParam(req, "size", DEFAULT_PAGE_SIZE);
            String q = req.getParameter("q");
            String sort = req.getParameter("sort");
            boolean asc = !"desc".equals(req.getParameter("dir"));
            String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;

            boolean showExcluded = "true".equals(req.getParameter("showExcluded"));
            boolean hideEmpty = "true".equals(req.getParameter("hideEmpty"));
            List<Design> all = store.designs().values().stream()
                .filter(d -> showExcluded || !store.isDesignExcluded(d.id()))
                .filter(d -> lower == null
                    || d.id().toLowerCase().contains(lower)
                    || d.canonicalName().toLowerCase().contains(lower))
                .collect(Collectors.toList());

            if (sort != null && !sort.isBlank())
            {
                Comparator<Design> cmp = switch (sort)
                {
                    case "canonicalName" -> Comparator.comparing(Design::canonicalName, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                    case "spinRef"       -> Comparator.comparing(
                                               (Design d2) -> { DesignDerived dd2 = cache.designDerived().get(d2.id()); return (dd2 != null && dd2.referenceFactors() != null && dd2.referenceFactors().spin() != null) ? dd2.referenceFactors().spin().value() : 0.0; },
                                               Comparator.<Double>naturalOrder());
                    case "nonSpinRef" -> Comparator.comparing(
                        (Design d2) ->
                        {
                            DesignDerived dd2 = cache.designDerived().get(d2.id());
                            return (dd2 != null && dd2.referenceFactors() != null && dd2.referenceFactors().nonSpin() != null) ? dd2.referenceFactors().nonSpin().value() : 0.0;
                        },
                        Comparator.<Double>naturalOrder());
                    case "twoHandedRef" -> Comparator.comparing(
                        (Design d2) ->
                        {
                            DesignDerived dd2 = cache.designDerived().get(d2.id());
                            return (dd2 != null && dd2.referenceFactors() != null && dd2.referenceFactors().twoHanded() != null) ? dd2.referenceFactors().twoHanded().value() : 0.0;
                        },
                        Comparator.<Double>naturalOrder());
                    case "boats"         -> Comparator.comparingInt(
                                               (Design d2) -> { DesignDerived dd2 = cache.designDerived().get(d2.id()); return dd2 != null ? dd2.boatIds().size() : 0; });
                    case "profile"       -> Comparator.comparingDouble(
                                               (Design d2) -> { DesignProfile p2 = cache.profilesByDesignId().get(d2.id()); return p2 != null ? p2.overallScore() : 0.0; });
                    case "year"          -> Comparator.comparingInt(
                                               (Design d2) -> { DesignProfileBuilder.DesignYear y2 = cache.designYear(d2.id()); return y2 != null ? y2.year() : 0; });
                    default              -> Comparator.comparing(Design::id, Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER));
                };
                all.sort(asc ? cmp : cmp.reversed());
            }

            List<Map<String, Object>> rows = all.stream().map(d ->
            {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id",            d.id());
                row.put("canonicalName", d.canonicalName());
                row.put("links",         d.links());
                DesignDerived dd = cache.designDerived().get(d.id());
                ReferenceFactors rf = (dd != null) ? dd.referenceFactors() : null;
                row.put("spinRef", rf != null && rf.spin() != null ? factorMap(rf.spin()) : null);
                row.put("nonSpinRef", rf != null && rf.nonSpin() != null ? factorMap(rf.nonSpin()) : null);
                row.put("twoHandedRef", rf != null && rf.twoHanded() != null ? factorMap(rf.twoHanded()) : null);
                row.put("boats",         dd != null ? dd.boatIds().size() : 0);
                row.put("excluded",      store.isDesignExcluded(d.id()));
                row.put("ignored",       store.isDesignIgnored(d.id()));
                row.put("noSpinnaker", store.isDesignNoSpinnaker(d.id()));
                row.put("oneDesign",   store.isDesignOneDesign(d.id()));
                row.put("designYear",  store.designYearOverride(d.id()));   // manual only (edit form)
                DesignProfileBuilder.DesignYear year = cache.designYear(d.id());
                row.put("year",        year != null ? year.year() : null);
                row.put("yearSource",  year == null ? null : "manual".equals(year.source()) ? "set manually"
                    : "earliest ORC age date of " + year.boats() + " boat" + (year.boats() != 1 ? "s" : ""));
                row.put("flags",       designFlags(d.id(), null));
                DesignProfile dp = cache.profilesByDesignId().get(d.id());
                row.put("profile",     dp != null ? dp.overallScore() : null);
                return row;
            }).collect(Collectors.toList());

            if (hideEmpty && sort != null && !sort.isBlank())
                rows.removeIf(r -> isEmptyValue(r.get(sort)));

            writeJson(resp, paginate(rows, page, size));
        }
        else
        {
            String id = sub.startsWith("/") ? sub.substring(1) : sub;
            Design design = store.designs().get(id);
            if (design == null)
            {
                resp.sendError(404);
                return;
            }
            // Include the catalogue-derived noSpinnaker flag in the detail response
            // (the @JsonIgnore on the record itself prevents auto-serialisation).
            Map<String, Object> detail = new LinkedHashMap<>();
            detail.put("id", design.id());
            detail.put("canonicalName", design.canonicalName());
            detail.put("aliases", design.aliases());
            detail.put("sources", design.sources());
            detail.put("lastUpdated", design.lastUpdated());
            detail.put("noSpinnaker", design.noSpinnaker());
            detail.put("oneDesign", store.isDesignOneDesign(design.id()));
            detail.put("flags", designFlags(design.id(), null));
            writeJson(resp, detail);
        }
    }

    /**
     * GET /api/races[/{id}] — race listing or single-race detail.
     * <p>
     * <b>List</b>: filters by optional {@code boatId}, {@code clubId}, or {@code seriesId},
     * supports free-text search ({@code q} matches race id, race name, or series name), pagination, and sort.
     * The {@code showExcluded} flag (default false) hides individually excluded races and races
     * where every finisher belongs to an excluded design. The {@code excludeNulls} flag removes
     * races with zero finishers. Each row includes series name, finisher count, excluded status,
     * and the PF reference time(s) if available from the cache.
     * <p>
     * <b>Detail</b>: returns the raw {@link org.mortbay.sailing.pf.data.Race} record; 404 if
     * not found.
     */
    private void handleRaces(String sub, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if (sub.isEmpty() || "/".equals(sub))
        {
            int page = parseIntParam(req, "page", 0);
            int size = parseIntParam(req, "size", DEFAULT_PAGE_SIZE);
            String q = req.getParameter("q");
            String sort = req.getParameter("sort");
            boolean asc = !"desc".equals(req.getParameter("dir"));
            String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;

            String filterBoatId   = req.getParameter("boatId");
            String filterClubId   = req.getParameter("clubId");
            String filterSeriesId = req.getParameter("seriesId");
            boolean showExcluded = "true".equals(req.getParameter("showExcluded"));
            boolean hideEmpty = "true".equals(req.getParameter("hideEmpty"));

            // Build series-id → name index for search matching
            Map<String, String> seriesNameById = new java.util.HashMap<>();
            if (lower != null)
            {
                for (Club c : store.clubs().values())
                    if (c.series() != null)
                        for (var s : c.series())
                            if (s.name() != null)
                                seriesNameById.put(s.id(), s.name().toLowerCase());
            }

            // Enrich all filtered rows — needed to allow sort by seriesName or finishers
            List<Map<String, Object>> enriched = store.races().values().stream()
                .filter(r -> filterBoatId   == null || raceContainsBoat(r, filterBoatId))
                .filter(r -> filterClubId   == null || filterClubId.equals(r.clubId()))
                .filter(r -> filterSeriesId == null || (r.seriesIds() != null && r.seriesIds().contains(filterSeriesId)))
                .filter(r -> lower == null
                    || r.id().toLowerCase().contains(lower)
                    || (r.clubId()  != null && r.clubId().toLowerCase().contains(lower))
                    || (r.name()    != null && r.name().toLowerCase().contains(lower))
                    || (r.seriesIds() != null && r.seriesIds().stream()
                            .anyMatch(sid -> seriesNameById.getOrDefault(sid, "").contains(lower))))
                .filter(r -> showExcluded || !isRaceEffectivelyExcluded(r))
                .map(this::raceRow)
                .collect(Collectors.toList());

            if (sort != null && !sort.isBlank())
                enriched.sort(mapComparator(sort, asc));

            if (hideEmpty)
            {
                // "Hide empty" on the races tab: drop races with no finishers. When a sort
                // column is active, also drop rows whose sort value is empty.
                enriched.removeIf(r -> isEmptyValue(r.get("finishers")));
                if (sort != null && !sort.isBlank())
                    enriched.removeIf(r -> isEmptyValue(r.get(sort)));
            }

            writeJson(resp, paginate(enriched, page, size));
        }
        else
        {
            String id = sub.startsWith("/") ? sub.substring(1) : sub;
            Race race = store.races().get(id);
            if (race == null)
            {
                resp.sendError(404);
                return;
            }
            writeJsonFull(resp, race);
        }
    }

    /**
     * GET /api/series/chart — returns PF-corrected time data for all races in a series,
     * grouped by race and division. Used by the series chart in the data browser.
     */
    private void handleSeriesChart(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String seriesId = req.getParameter("seriesId");
        if (seriesId == null || seriesId.isBlank()) { resp.sendError(400); return; }

        // Find the series and its races
        Series series = null;
        Club owningClub = null;
        for (Club club : store.clubs().values())
        {
            if (club.series() == null) continue;
            for (Series s : club.series())
            {
                if (seriesId.equals(s.id()))
                {
                    series = s;
                    owningClub = club;
                    break;
                }
            }
            if (series != null) break;
        }
        if (series == null || series.raceIds() == null) { resp.sendError(404); return; }

        // Build chart data: one entry per race, each containing divisions with finisher data
        List<Map<String, Object>> racesData = new ArrayList<>();
        for (String raceId : series.raceIds())
        {
            Race race = store.races().get(raceId);
            if (race == null || race.divisions() == null) continue;

            // Per-division reference times (T₀) for BCF — same recipe as the division
            // endpoint: bcf = T₀ / elapsed so a 1.000 reference boat lands at x=1.
            var rd = cache.raceDerived().get(raceId);
            Map<String, Double> refSecsByDivName = new java.util.HashMap<>();
            if (rd != null && rd.divisionPfs() != null)
            {
                for (DivisionPf dpf : rd.divisionPfs())
                {
                    if (dpf.referenceTimeNanos() > 0)
                        refSecsByDivName.put(dpf.divisionName(),
                            dpf.referenceTimeNanos() / 1_000_000_000.0);
                }
            }

            List<Map<String, Object>> divisionsData = new ArrayList<>();
            for (Division div : race.divisions())
            {
                Double refSec = refSecsByDivName.get(div.name());
                List<Map<String, Object>> finishers = new ArrayList<>();
                for (Finisher f : div.finishers())
                {
                    BoatDerived bd = derivedFor(f);
                    if (bd == null || f.elapsedTime() == null) continue;

                    BoatPf pf = bd.pf();
                    ReferenceFactors rf = bd.referenceFactors();
                    String variant = finisherVariant(race, div, f);
                    Factor pfFactor = selectVariantFactor(pf, rf, variant, true);
                    Factor rfFactor = selectVariantFactor(pf, rf, variant, false);

                    double elapsedSec = f.elapsedTime().toSeconds();
                    Double pfVal = pfFactor != null && !Double.isNaN(pfFactor.value()) ? pfFactor.value() : null;
                    Double rfVal = rfFactor != null && !Double.isNaN(rfFactor.value()) ? rfFactor.value() : null;
                    Double pfWeight = pfFactor != null && !Double.isNaN(pfFactor.weight()) ? pfFactor.weight() : null;
                    Double rfWeight = rfFactor != null && !Double.isNaN(rfFactor.weight()) ? rfFactor.weight() : null;

                    String designId = bd.boat().designId();
                    Design design = designId != null ? store.designs().get(designId) : null;
                    Map<String, Object> fm = new LinkedHashMap<>();
                    fm.put("boatId", f.boatId());
                    fm.put("name", enteredAs(f).name());
                    fm.put("sailNumber", enteredAs(f).sailNumber());
                    fm.put("designId", designId);
                    fm.put("designName", design != null ? design.canonicalName() : null);
                    fm.put("designFlags", designFlags(designId, f.boatId()));
                    fm.put("variant", variant);
                    fm.put("elapsed", elapsedSec);
                    fm.put("pf", pfVal);
                    fm.put("pfWeight", pfWeight);
                    fm.put("rf", rfVal);
                    fm.put("rfWeight", rfWeight);
                    fm.put("pfCorrected", pfVal != null && pfVal > 0 ? elapsedSec * pfVal : null);
                    fm.put("rfCorrected", rfVal != null && rfVal > 0 ? elapsedSec * rfVal : null);
                    fm.put("bcf", refSec != null && refSec > 0 && elapsedSec > 0 ? refSec / elapsedSec : null);
                    finishers.add(fm);
                }

                // Sort by PF ascending, nulls last
                finishers.sort(Comparator.comparing(
                    m -> (Double) m.get("pf"), Comparator.nullsFirst(Comparator.naturalOrder())));

                if (!finishers.isEmpty())
                {
                    Map<String, Object> divMap = new LinkedHashMap<>();
                    divMap.put("name", div.name());
                    divMap.put("finishers", finishers);
                    divisionsData.add(divMap);
                }
            }

            if (!divisionsData.isEmpty())
            {
                Map<String, Object> raceMap = new LinkedHashMap<>();
                raceMap.put("raceId", raceId);
                raceMap.put("raceName", raceName(race));
                raceMap.put("date", race.date() != null ? race.date().toString() : null);
                raceMap.put("divisions", divisionsData);
                racesData.add(raceMap);
            }
        }

        // Sort races by date
        racesData.sort(Comparator.comparing(
            m -> (String) m.get("date"), Comparator.nullsFirst(Comparator.naturalOrder())));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("seriesId", seriesId);
        result.put("seriesName", series.name());
        result.put("club", owningClub.shortName() != null ? owningClub.shortName() : owningClub.id());
        result.put("races", racesData);
        writeJson(resp, result);
    }

    /**
     * GET /api/series — series listing (no single-series detail endpoint exists).
     * <p>
     * Iterates all persisted clubs and their non-catch-all series, joining each series with its
     * races via an in-memory index keyed by series ID. Supports free-text search ({@code q}
     * matches series name, club short name, or club id), optional {@code clubId} filter, and
     * {@code excludeEmpty} flag (default false) to hide series with no imported races.
     * Each row includes first/last race date and race count. Supports pagination and sort.
     */
    private void handleSeries(String sub, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        if (!sub.isEmpty() && !"/".equals(sub)) { resp.sendError(404); return; }

        int page = parseIntParam(req, "page", 0);
        int size = parseIntParam(req, "size", DEFAULT_PAGE_SIZE);
        String q = req.getParameter("q");
        String sort = req.getParameter("sort");
        boolean asc = !"desc".equals(req.getParameter("dir"));
        String lower = q != null && !q.isBlank() ? q.toLowerCase() : null;
        String filterClubId = req.getParameter("clubId");
        String filterId = req.getParameter("id");
        boolean excludeEmpty = "true".equals(req.getParameter("excludeEmpty"));
        boolean showExcluded = "true".equals(req.getParameter("showExcluded"));
        SeriesType filterType = SeriesType.parse(req.getParameter("type"));

        // Index races by seriesId for fast lookup
        Map<String, List<Race>> racesBySeries = new java.util.HashMap<>();
        for (Race r : store.races().values())
        {
            if (r.seriesIds() == null) continue;
            for (String sid : r.seriesIds())
                racesBySeries.computeIfAbsent(sid, k -> new ArrayList<>()).add(r);
        }

        List<Map<String, Object>> rows = new ArrayList<>();
        for (Club club : store.clubs().values())
        {
            if (club.series() == null) continue;
            if (filterClubId != null && !filterClubId.equals(club.id())) continue;
            String clubShort = club.shortName() != null ? club.shortName() : club.id();
            for (var s : club.series())
            {
                if (s.isCatchAll()) continue;
                if (filterId != null && !filterId.equals(s.id()))
                    continue;
                // Matching the ID matters as well as the name: linking to a series
                // (series.html?id=…) seeds the search box with the full series ID, so
                // without this a direct link finds nothing.
                if (lower != null
                    && !s.id().toLowerCase().contains(lower)
                    && !s.name().toLowerCase().contains(lower)
                    && !clubShort.toLowerCase().contains(lower)
                    && !club.id().toLowerCase().contains(lower)) continue;

                List<Race> seriesRaces = racesBySeries.getOrDefault(s.id(), List.of());
                if (excludeEmpty && seriesRaces.isEmpty()) continue;
                LocalDate firstDate = seriesRaces.stream()
                    .map(Race::date).filter(java.util.Objects::nonNull)
                    .min(Comparator.naturalOrder()).orElse(null);
                LocalDate lastDate = seriesRaces.stream()
                    .map(Race::date).filter(java.util.Objects::nonNull)
                    .max(Comparator.naturalOrder()).orElse(null);

                boolean excluded = store.isSeriesExcluded(s.name());
                boolean clubExcluded = store.isClubExcluded(club.id());
                if (!showExcluded && (excluded || clubExcluded)) continue;
                SeriesType seriesType = store.seriesType(s.id());
                if (filterType != null && seriesType != filterType) continue;

                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id",         s.id());
                row.put("clubId",     club.id());
                row.put("club",       clubShort);
                row.put("clubShortName", clubShort);
                row.put("clubLongName",  club.longName());
                row.put("name",       s.name());
                row.put("firstDate",  firstDate);
                row.put("lastDate",   lastDate);
                row.put("races",      seriesRaces.size());
                row.put("excluded",   excluded);
                row.put("exclusionReason", store.seriesExclusionReason(s.name()));
                row.put("clubExcluded", clubExcluded);
                row.put("seriesType", seriesType.code());
                row.put("seriesTypeSet", store.isSeriesTypeSet(s.id()));
                // Only worked out when filtering for Unknown series, where it is shown.
                String entriesType = filterType == SeriesType.UNKNOWN ? entriesType(seriesRaces) : null;
                if (filterType == SeriesType.UNKNOWN)
                    row.put("entriesType", entriesType);
                // Sort key matching the Type column's text, e.g. "unknown(mixed)".
                row.put("seriesTypeSort", entriesType == null ? seriesType.code()
                    : seriesType.code() + "(" + entriesType + ")");
                rows.add(row);
            }
        }

        if (sort != null && !sort.isBlank())
            rows.sort(mapComparator(sort, asc));

        writeJson(resp, paginate(rows, page, size));
    }

    /**
     * What a series' finishers actually sailed, by {@link EntryVariant#of}: "spin", "ns",
     * "2h", "mixed" when more than one, or null when there are no finishers.
     */
    private String entriesType(List<Race> races)
    {
        java.util.EnumSet<EntryVariant> seen = java.util.EnumSet.noneOf(EntryVariant.class);
        for (Race r : races)
        {
            if (r.divisions() == null) continue;
            SeriesType raceType = store.raceSeriesType(r);
            for (var d : r.divisions())
            {
                if (d.finishers() == null) continue;
                for (var f : d.finishers())
                    seen.add(EntryVariant.of(raceType, d, f, store.isBoatNoSpinnakerDesign(f.boatId())));
            }
        }
        if (seen.isEmpty()) return null;
        if (seen.size() > 1) return SeriesType.MIXED.code();
        return switch (seen.iterator().next())
        {
            case SPIN -> SeriesType.SPIN.code();
            case NON_SPIN -> SeriesType.NON_SPIN.code();
            case TWO_HANDED -> SeriesType.TWO_HANDED.code();
        };
    }

    /**
     * A finisher's boat analysis: under the boat's ID or, until the analysis next runs after a
     * link or rename re-keyed the boat, under one of its other identity IDs.
     */
    private BoatDerived derivedFor(Finisher f)
    {
        BoatDerived bd = cache.boatDerived().get(f.boatId());
        if (bd != null)
            return bd;
        Boat boat = store.boat(f.boatId());
        if (boat != null)
            for (String id : boat.identities().keySet())
                if ((bd = cache.boatDerived().get(id)) != null)
                    return bd;
        return cache.boatDerived().get(f.identityId());
    }

    /** The identity a finisher was entered as (its sail number and name then). */
    private Identity enteredAs(Finisher f)
    {
        Boat b = store.boat(f.identityId());
        if (b == null)
            b = store.boat(f.boatId());
        return b != null ? b.identity() : new Identity(null, f.boatId(), null, null, List.of(), false, List.of(), List.of(), List.of());
    }

    private static boolean raceContainsBoat(Race r, String boatId)
    {
        if (r.divisions() == null) return false;
        for (var div : r.divisions())
            for (var f : div.finishers())
                if (boatId.equals(f.boatId())) return true;
        return false;
    }

    /**
     * True when the race is excluded for the default view: explicit race exclusion,
     * club exclusion of the race's club, explicit exclusion of any of its series,
     * or {@link #isRaceAllExcluded} (all finishers' designs excluded).
     */
    private boolean isRaceEffectivelyExcluded(Race r)
    {
        if (store.isRaceExcluded(r.id())) return true;
        if (r.clubId() != null && store.isClubExcluded(r.clubId())) return true;
        if (r.seriesIds() != null && !r.seriesIds().isEmpty())
        {
            var club = store.clubs().get(r.clubId());
            if (club != null && club.series() != null)
            {
                for (String sid : r.seriesIds())
                    for (var s : club.series())
                        if (sid.equals(s.id()) && store.isSeriesExcluded(s.name()))
                            return true;
            }
        }
        return isRaceAllExcluded(r);
    }

    private boolean isRaceAllExcluded(Race r)
    {
        if (r.divisions() == null || r.divisions().isEmpty())
            return false;
        for (var div : r.divisions())
        {
            if (div.finishers() == null || div.finishers().isEmpty())
                continue;
            for (var f : div.finishers())
            {
                Boat b = store.boats().get(boatKey(f.boatId()));
                if (b == null || b.designId() == null || !store.isDesignExcluded(b.designId()))
                    return false;
            }
        }
        return true;
    }

    private Map<String, Object> raceRow(Race r)
    {
        // Series name: look up via first seriesId in the owning club
        String seriesName = null;
        boolean anySeriesExcluded = false;
        if (r.seriesIds() != null && !r.seriesIds().isEmpty())
        {
            String firstSeriesId = r.seriesIds().getFirst();
            var club = store.clubs().get(r.clubId());
            if (club != null && club.series() != null)
            {
                for (String sid : r.seriesIds())
                {
                    for (var s : club.series())
                    {
                        if (sid.equals(s.id()))
                        {
                            if (sid.equals(firstSeriesId))
                                seriesName = s.name();
                            if (store.isSeriesExcluded(s.name()))
                                anySeriesExcluded = true;
                            break;
                        }
                    }
                }
            }
        }

        // Finisher count: sum across all divisions
        int finishers = 0;
        if (r.divisions() != null)
            for (var div : r.divisions())
                if (div.finishers() != null)
                    finishers += div.finishers().size();

        Map<String, Object> row = new LinkedHashMap<>();
        String firstSeriesId = (r.seriesIds() != null && !r.seriesIds().isEmpty())
            ? r.seriesIds().getFirst() : null;
        row.put("id", r.id());
        row.put("clubId", r.clubId());
        putClubNaming(row, r.clubId());
        row.put("clubExcluded", r.clubId() != null && store.isClubExcluded(r.clubId()));
        row.put("date", r.date());
        row.put("seriesName", seriesName);
        row.put("seriesId", firstSeriesId);
        row.put("seriesExcluded", anySeriesExcluded);
        row.put("name", raceName(r));
        row.put("finishers", finishers);
        row.put("excluded", store.isRaceExcluded(r.id()));
        row.put("exclusionReason", store.raceExclusionReason(r.id()));

        var rd = cache.raceDerived().get(r.id());
        if (rd != null && rd.divisionPfs() != null && !rd.divisionPfs().isEmpty())
        {
            var divs = rd.divisionPfs();
            String refTime = divs.size() == 1
                ? formatRefTime(divs.getFirst().referenceTimeNanos())
                : IntStream.range(0, divs.size())
                    .mapToObj(i -> {
                        var dh = divs.get(i);
                        String label = dh.divisionName() != null ? dh.divisionName()
                            : "Div " + (char)('A' + i);
                        return label + ": " + formatRefTime(dh.referenceTimeNanos());
                    })
                    .collect(Collectors.joining(" / "));
            row.put("referenceTime", refTime);
        }

        return row;
    }

    private static String formatRefTime(double nanos)
    {
        long seconds = Math.round(nanos / 1_000_000_000.0);
        long h = seconds / 3600;
        long m = (seconds % 3600) / 60;
        long s = seconds % 60;
        return String.format("%d:%02d:%02d", h, m, s);
    }

    /**
     * GET /api/pf/quality — returns convergence and quality metrics from the last PF run.
     * <p>
     * Serialises the {@link org.mortbay.sailing.pf.analysis.PfQuality} snapshot held in the
     * cache: boat count, total entries, iterations (inner/outer, converged flags), final deltas,
     * residual distribution (median, IQR, 95th percentile), down-weighted entry count,
     * high-dispersion division count, median boat confidence, outer-loop delta trace, and
     * the full PF configuration used. Returns 404 if no PF run has completed yet.
     */
    private void handlePfQuality(HttpServletResponse resp) throws IOException
    {
        PfQuality q = cache.pfQuality();
        if (q == null)
        {
            resp.sendError(404);
            return;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("boatsWithPf", q.boatsWithPf());
        result.put("totalEntries", q.totalEntries());
        result.put("divisionsUsed", q.divisionsUsed());
        result.put("innerIterations", q.innerIterations());
        result.put("outerIterations", q.outerIterations());
        result.put("innerConverged", q.innerConverged());
        result.put("outerConverged", q.outerConverged());
        result.put("finalMaxDelta", q.finalMaxDelta());
        result.put("finalMaxWeightChange", q.finalMaxWeightChange());
        result.put("medianResidual", q.medianResidual());
        result.put("iqrResidual", q.iqrResidual());
        result.put("pct95Residual", q.pct95Residual());
        result.put("downWeightedEntries", q.downWeightedEntries());
        result.put("highDispersionDivisions", q.highDispersionDivisions());
        result.put("medianBoatConfidence", q.medianBoatConfidence());
        result.put("outerDeltaTrace", q.outerDeltaTrace());
        result.put("finalMaxPfDelta", q.finalMaxPfDelta());
        result.put("outerPfDeltaTrace", q.outerPfDeltaTrace());
        Map<String, Object> cfg = new LinkedHashMap<>();
        cfg.put("lambda", q.config().lambda());
        cfg.put("convergenceThreshold", q.config().convergenceThreshold());
        cfg.put("maxInnerIterations", q.config().maxInnerIterations());
        cfg.put("maxOuterIterations", q.config().maxOuterIterations());
        cfg.put("outlierK", q.config().outlierK());
        cfg.put("asymmetryFactor", q.config().asymmetryFactor());
        cfg.put("outerDampingFactor", q.config().outerDampingFactor());
        cfg.put("outerConvergenceThreshold", q.config().outerConvergenceThreshold());
        cfg.put("outerPfConvergenceThreshold", q.config().outerPfConvergenceThreshold());
        cfg.put("logOuterDiagnostics", q.config().logOuterDiagnostics());
        cfg.put("dubiousFactor", q.config().dubiousFactor());
        cfg.put("maxFactor", q.config().maxFactor());
        result.put("config", cfg);
        writeJson(resp, result);
    }

    /**
     * GET /api/importers — returns the current importer configuration and global schedule.
     * <p>
     * For each configured importer entry emits its name, mode, schedule/startup flags, and
     * current running status. Also includes the global schedule (days and time), key analysis
     * parameters ({@code targetIrcYear}, {@code outlierSigma}, {@code minAnalysisR2}), the full
     * PF optimiser configuration, and sliding-average settings. Used to populate the admin
     * schedule/settings panel.
     */
    private void handleImporters(HttpServletResponse resp) throws IOException
    {
        TaskService.ImportStatus status = _taskService.currentStatus();
        Map<String, java.time.Instant> lastRunTimes = _taskService.lastRunTimes();
        List<Map<String, Object>> entries = new ArrayList<>();
        for (TaskService.ImporterEntry e : _taskService.importerEntries())
        {
            boolean isRunning = status != null
                && e.name().equals(status.importerName())
                && e.mode().equals(status.mode());
            java.time.Instant lastRun = lastRunTimes.get(e.name() + "/" + e.mode());
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", e.name());
            row.put("mode", e.mode());
            row.put("includeInSchedule", e.includeInSchedule());
            row.put("runAtStartup", e.runAtStartup());
            row.put("unavailable", _taskService.unavailableReason(e.name()));
            row.put("status", isRunning ? "running" : "idle");
            row.put("lastRun", lastRun != null ? lastRun.toString() : null);
            entries.add(row);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("entries", entries);
        result.put("schedule", _taskService.globalSchedule());
        result.put("targetIrcYear", _taskService.targetIrcYear());
        result.put("outlierSigma", _taskService.outlierSigma());
        result.put("minAnalysisR2", _taskService.minAnalysisR2());
        result.put("minAnalysisPairs", _taskService.minAnalysisPairs());
        Map<String, Object> pfConfig = new LinkedHashMap<>();
        pfConfig.put("lambda", _taskService.pfLambda());
        pfConfig.put("convergenceThreshold", _taskService.pfConvergenceThreshold());
        pfConfig.put("maxInnerIterations", _taskService.pfMaxInnerIterations());
        pfConfig.put("maxOuterIterations", _taskService.pfMaxOuterIterations());
        pfConfig.put("outlierK", _taskService.pfOutlierK());
        pfConfig.put("asymmetryFactor", _taskService.pfAsymmetryFactor());
        pfConfig.put("outerDampingFactor", _taskService.pfOuterDampingFactor());
        pfConfig.put("outerConvergenceThreshold", _taskService.pfOuterConvergenceThreshold());
        pfConfig.put("crossVariantLambda", _taskService.pfCrossVariantLambda());
        pfConfig.put("graphCrossVariantLambda", _taskService.pfGraphCrossVariantLambda());
        pfConfig.put("noRaceFallbackWeight", _taskService.pfNoRaceFallbackWeight());
        pfConfig.put("outerPfConvergenceThreshold", _taskService.pfOuterPfConvergenceThreshold());
        pfConfig.put("logOuterDiagnostics", _taskService.pfLogOuterDiagnostics());
        pfConfig.put("dubiousFactor", _taskService.pfDubiousFactor());
        pfConfig.put("maxFactor", _taskService.pfMaxFactor());
        pfConfig.put("ageHalfLifeYears", _taskService.pfAgeHalfLifeYears());
        pfConfig.put("variantOrderLambda", _taskService.pfVariantOrderLambda());
        result.put("pfConfig", pfConfig);
        result.put("slidingAverageCount", _taskService.slidingAverageCount());
        result.put("slidingAverageDrops", _taskService.slidingAverageDrops());
        writeJson(resp, result);
    }

    /**
     * GET /api/importers/status — returns the live status of any currently-running import task.
     * <p>
     * If no import is running, returns {@code {"running": false}}. Otherwise returns the
     * importer name, mode, start timestamp, whether the run was scheduler-triggered, and
     * (for the SailSys race importer) the current race ID being fetched.
     */
    private void handleImporterStatus(HttpServletResponse resp) throws IOException
    {
        TaskService.ImportStatus status = _taskService.currentStatus();
        if (status == null)
        {
            writeJson(resp, Map.of("running", false));
        }
        else
        {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("running", true);
            m.put("name", status.importerName());
            m.put("mode", status.mode());
            m.put("startedAt", status.startedAt().toString());
            m.put("scheduledRun", _taskService.isScheduledRunActive());
            writeJson(resp, m);
        }
    }

    /**
     * POST /api/importers/{name}/run — submits an import task for asynchronous execution.
     * <p>
     * Accepts {@code mode} (query param, e.g. "api" or "cache") and optional {@code startId}
     * (for the SailSys importer, the race ID to resume from). Delegates to
     * {@link TaskService#submit}; returns 202 Accepted if the task was enqueued, or 409 Conflict
     * if another import is already running.
     */
    private void handleImporterRun(String name, String mode, HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String unavailable = _taskService.unavailableReason(name);
        if (unavailable != null)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", unavailable));
            return;
        }
        boolean accepted = _taskService.submit(name, mode, 1);
        if (accepted)
        {
            resp.setStatus(202);
            writeJson(resp, Map.of("accepted", true, "name", name, "mode", mode));
        }
        else
        {
            resp.setStatus(409);
            writeJson(resp, Map.of("error", "An import is already running"));
        }
    }

    /**
     * POST /api/schedule — updates the global import schedule and all tunable analysis parameters.
     * <p>
     * Reads a JSON body containing the importer list (name, mode, includeInSchedule, runAtStartup
     * flags), schedule days and time, and optional overrides for {@code targetIrcYear},
     * {@code outlierSigma}, and all PF optimiser parameters (lambda, convergence thresholds,
     * iteration limits, outlier-K, asymmetry factor, damping factor, cross-variant lambda).
     * Delegates to {@link TaskService#setConfig}, which persists the new config to
     * {@code admin.yaml} and reschedules the next automatic run. Responds 400 if any parameter
     * cannot be parsed.
     */
    @SuppressWarnings("unchecked")
    private void handleSetSchedule(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        try
        {
            Map<String, Object> body = MAPPER.readValue(req.getInputStream(), Map.class);
            List<String> dayStrs = (List<String>) body.getOrDefault("days", List.of());
            List<DayOfWeek> days = dayStrs.stream()
                .map(d -> DayOfWeek.valueOf(d.toUpperCase())).toList();
            String timeStr = (String) body.getOrDefault("time", "03:00");
            LocalTime time = LocalTime.parse(timeStr);

            List<Map<String, Object>> importerMaps =
                (List<Map<String, Object>>) body.getOrDefault("importers", List.of());
            List<TaskService.ImporterEntry> entries = importerMaps.stream()
                .map(m -> new TaskService.ImporterEntry(
                    (String) m.get("name"),
                    (String) m.get("mode"),
                    Boolean.TRUE.equals(m.get("includeInSchedule")),
                    Boolean.TRUE.equals(m.get("runAtStartup"))))
                .toList();

            Object rawYear = body.get("targetIrcYear");
            Integer targetIrcYear = (rawYear instanceof Number n && n.intValue() > 0)
                ? n.intValue() : null;

            Object rawSigma = body.get("outlierSigma");
            Double outlierSigma = (rawSigma instanceof Number n && n.doubleValue() > 0)
                ? n.doubleValue() : null;

            // PF config params
            Object rawLambda = body.get("pfLambda");
            Double pfLambda = (rawLambda instanceof Number n2 && n2.doubleValue() > 0)
                ? n2.doubleValue() : null;
            Object rawThreshold = body.get("pfConvergenceThreshold");
            Double pfConvergenceThreshold = (rawThreshold instanceof Number n3 && n3.doubleValue() > 0)
                ? n3.doubleValue() : null;
            Object rawMaxInner = body.get("pfMaxInnerIterations");
            Integer pfMaxInnerIterations = (rawMaxInner instanceof Number n4 && n4.intValue() > 0)
                ? n4.intValue() : null;
            Object rawMaxOuter = body.get("pfMaxOuterIterations");
            Integer pfMaxOuterIterations = (rawMaxOuter instanceof Number n5 && n5.intValue() > 0)
                ? n5.intValue() : null;
            Object rawOutlierK = body.get("pfOutlierK");
            Double pfOutlierK = (rawOutlierK instanceof Number n6 && n6.doubleValue() > 0)
                ? n6.doubleValue() : null;
            Object rawAsymmetry = body.get("pfAsymmetryFactor");
            Double pfAsymmetryFactor = (rawAsymmetry instanceof Number n7 && n7.doubleValue() > 0)
                ? n7.doubleValue() : null;
            Object rawDamping = body.get("pfOuterDampingFactor");
            Double pfOuterDampingFactor = (rawDamping instanceof Number n8 && n8.doubleValue() > 0 && n8.doubleValue() <= 1.0)
                ? n8.doubleValue() : null;
            Object rawOuterConvergence = body.get("pfOuterConvergenceThreshold");
            Double pfOuterConvergenceThreshold = (rawOuterConvergence instanceof Number n9 && n9.doubleValue() > 0)
                ? n9.doubleValue() : null;
            Object rawCrossVariant = body.get("pfCrossVariantLambda");
            Double pfCrossVariantLambda = (rawCrossVariant instanceof Number n10 && n10.doubleValue() >= 0)
                ? n10.doubleValue() : null;
            Object rawGraphCrossVariant = body.get("pfGraphCrossVariantLambda");
            Double pfGraphCrossVariantLambda = (rawGraphCrossVariant instanceof Number n11 && n11.doubleValue() >= 0)
                ? n11.doubleValue() : null;
            Object rawNoRaceFallback = body.get("pfNoRaceFallbackWeight");
            Double pfNoRaceFallbackWeight = (rawNoRaceFallback instanceof Number n12
                && n12.doubleValue() >= 0 && n12.doubleValue() <= 1.0)
                ? n12.doubleValue() : null;
            Object rawOuterPfConvergence = body.get("pfOuterPfConvergenceThreshold");
            Double pfOuterPfConvergenceThreshold = (rawOuterPfConvergence instanceof Number n13 && n13.doubleValue() > 0)
                ? n13.doubleValue() : null;
            Object rawLogDiag = body.get("pfLogOuterDiagnostics");
            Boolean pfLogOuterDiagnostics = (rawLogDiag instanceof Boolean b1) ? b1 : null;
            Object rawDubious = body.get("pfDubiousFactor");
            Double pfDubiousFactor = (rawDubious instanceof Number n14 && n14.doubleValue() > 0)
                ? n14.doubleValue() : null;
            Object rawMaxFactor = body.get("pfMaxFactor");
            Double pfMaxFactor = (rawMaxFactor instanceof Number n15 && n15.doubleValue() > 0)
                ? n15.doubleValue() : null;
            // 0 is meaningful (no age decay), so accept any non-negative value.
            Object rawAgeHalfLife = body.get("pfAgeHalfLifeYears");
            Double pfAgeHalfLifeYears = (rawAgeHalfLife instanceof Number n16 && n16.doubleValue() >= 0)
                ? n16.doubleValue() : null;
            Object rawVariantOrder = body.get("pfVariantOrderLambda");
            Double pfVariantOrderLambda = (rawVariantOrder instanceof Number n17 && n17.doubleValue() >= 0)
                ? n17.doubleValue() : null;

            _taskService.setConfig(entries, new TaskService.GlobalSchedule(days, time),
                targetIrcYear, outlierSigma,
                pfLambda, pfConvergenceThreshold, pfMaxInnerIterations, pfMaxOuterIterations,
                pfOutlierK, pfAsymmetryFactor, pfOuterDampingFactor, pfOuterConvergenceThreshold,
                pfCrossVariantLambda, pfGraphCrossVariantLambda,
                pfNoRaceFallbackWeight,
                pfOuterPfConvergenceThreshold, pfLogOuterDiagnostics,
                pfDubiousFactor, pfMaxFactor, pfAgeHalfLifeYears, pfVariantOrderLambda);
            resp.setStatus(200);
            writeJson(resp, Map.of("ok", true));
        }
        catch (Exception e)
        {
            resp.setStatus(400);
            writeJson(resp, Map.of("error", e.getMessage()));
        }
    }

    /** Returns the race name, falling back to the ISO date string for unnamed races. */
    private static String raceName(Race race)
    {
        if (race == null) return null;
        String n = race.name();
        return (n != null && !n.isBlank()) ? n
            : race.date() != null ? race.date().toString() : null;
    }

    @SuppressWarnings("unchecked")
    private Comparator<Map<String, Object>> mapComparator(String key, boolean asc)
    {
        Comparator<Map<String, Object>> cmp = (a, b) ->
        {
            Object av = a.get(key);
            Object bv = b.get(key);
            if (av == null && bv == null) return 0;
            if (av == null) return -1;  // empty/null sorts low
            if (bv == null) return 1;
            if (av instanceof String as && bv instanceof String bs)
                return String.CASE_INSENSITIVE_ORDER.compare(as, bs);
            if (av instanceof Comparable && bv instanceof Comparable)
                return ((Comparable<Object>) av).compareTo(bv);
            return av.toString().compareToIgnoreCase(bv.toString());
        };
        return asc ? cmp : cmp.reversed();
    }

    /**
     * Treats an item as "empty" for the purpose of the Hide-empty filter:
     * null, a blank {@link CharSequence}, or a {@link Number} whose value is zero.
     */
    private static boolean isEmptyValue(Object v)
    {
        if (v == null) return true;
        if (v instanceof CharSequence cs) return cs.toString().isBlank();
        if (v instanceof Number n) return n.doubleValue() == 0.0;
        return false;
    }

    /**
     * Resolves the {@link Club} matching an id, preferring persisted records over the seed
     * catalogue (matches the fallback pattern used elsewhere in this servlet).
     */
    private Club resolveClub(String id)
    {
        if (id == null) return null;
        Club c = store.clubs().get(id);
        if (c == null) c = store.clubSeed().get(id);
        return c;
    }

    /**
     * Fills {@code clubShortName} and {@code clubLongName} on the row from the club catalogue.
     * Both fields are set to null if the club id is unknown.
     */
    private void putClubNaming(Map<String, Object> row, String clubId)
    {
        Club c = resolveClub(clubId);
        row.put("clubShortName", c != null ? c.shortName() : null);
        row.put("clubLongName",  c != null ? c.longName()  : null);
    }

    /**
     * Builds parallel {id, shortName, longName} entries for a list of club ids.
     */
    private List<Map<String, Object>> clubNamings(List<String> clubIds)
    {
        if (clubIds == null || clubIds.isEmpty())
            return List.of();
        List<Map<String, Object>> out = new ArrayList<>(clubIds.size());
        for (String id : clubIds)
        {
            Club c = resolveClub(id);
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", id);
            row.put("shortName", c != null ? c.shortName() : null);
            row.put("longName", c != null ? c.longName() : null);
            row.put("excluded", store.isClubExcluded(id));
            out.add(row);
        }
        return out;
    }

    private <T> Map<String, Object> paginate(List<T> all, int page, int size)
    {
        int total = all.size();
        int from = Math.min(page * size, total);
        int to = Math.min(from + size, total);
        return Map.of(
            "items", all.subList(from, to),
            "total", total,
            "page", page,
            "size", size
        );
    }

    private int parseIntParam(HttpServletRequest req, String name, int defaultValue)
    {
        String v = req.getParameter(name);
        if (v == null)
            return defaultValue;
        try
        {
            return Integer.parseInt(v);
        }
        catch (NumberFormatException e)
        {
            return defaultValue;
        }
    }

    private void writeJson(HttpServletResponse resp, Object obj) throws IOException
    {
        MAPPER.writerWithDefaultPrettyPrinter().writeValue(resp.getWriter(), obj);
    }

    private void writeJsonFull(HttpServletResponse resp, Object obj) throws IOException
    {
        resp.setContentType("application/json;charset=utf-8");
        MAPPER_FULL.writerWithDefaultPrettyPrinter().writeValue(resp.getWriter(), obj);
    }

    /**
     * GET /api/comparison/design-candidates — returns candidate designs for the design-vs-design
     * comparison chart.
     * <p>
     * Accepts an optional {@code designAId} to restrict candidates to designs that have
     * co-raced (in the same division) with any boat of design A, and an optional {@code q}
     * text filter. Excluded designs are always omitted. Results are sorted by canonical name
     * and capped at 200. Each entry includes the design's spin and nonSpin RF.
     */
    /**
     * The display suffix for a design's flags, shown after its name wherever it appears:
     * {@code " (OD)"}, {@code " (no spin)"}, {@code " (OD, no spin)"}, or {@code ""}. With a
     * {@code boatId}, a boat modified from its design shows "modified" in place of "OD".
     */
    private String designFlags(String designId, String boatId)
    {
        if (designId == null)
            return "";
        List<String> flags = new ArrayList<>();
        if (boatId != null && store.isBoatModified(boatId))
            flags.add("modified");
        else if (store.isDesignOneDesign(designId))
            flags.add("OD");
        if (store.isDesignNoSpinnaker(designId))
            flags.add("no spin");
        return flags.isEmpty() ? "" : " (" + String.join(", ", flags) + ")";
    }

    /**
     * The boats that represent a design on the design-comparison charts: its member boats,
     * less those flagged modified from the design unless {@code includeModified}
     * (the page's "Include modified boats" tick box).
     */
    private Set<String> designMembers(DesignDerived dd, boolean includeModified)
    {
        if (dd.boatIds() == null)
            return Set.of();
        return dd.boatIds().stream()
            .filter(id -> includeModified || !store.isBoatModified(id))
            .collect(Collectors.toSet());
    }

    /**
     * Returns the set of design ids that have co-raced (share a race division) with at
     * least one boat of the given anchor design. Returns null if the anchor design or
     * its member-boat set is unknown.
     */
    private Set<String> coRacingDesigns(String anchorId)
    {
        DesignDerived dda = cache.designDerived().get(anchorId);
        if (dda == null || dda.boatIds() == null) return null;
        Set<String> out = new HashSet<>();
        for (String boatId : dda.boatIds())
        {
            BoatDerived bd = cache.boatDerived().get(boatId);
            if (bd == null) continue;
            for (String raceId : bd.raceIds())
            {
                Race race = store.races().get(raceId);
                if (race == null || race.divisions() == null) continue;
                for (var div : race.divisions())
                {
                    boolean hasAnchor = div.finishers().stream()
                        .anyMatch(f -> dda.boatIds().contains(f.boatId()));
                    if (!hasAnchor) continue;
                    for (var f : div.finishers())
                    {
                        BoatDerived other = derivedFor(f);
                        if (other != null && other.boat().designId() != null)
                            out.add(other.boat().designId());
                    }
                }
            }
        }
        return out;
    }

    private void handleDesignComparisonCandidates(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String designAId   = req.getParameter("designAId");
        String designIdsIn = req.getParameter("designIds");
        String q           = req.getParameter("q");
        String lowerQ      = q != null && !q.isBlank() ? q.toLowerCase() : null;
        boolean allAvailable = "true".equals(req.getParameter("allAvailable"));

        // Build the anchor set: if designIds is given, intersect co-racers across all of them;
        // otherwise fall back to the legacy single designAId behaviour.
        List<String> anchors = new ArrayList<>();
        if (designIdsIn != null && !designIdsIn.isBlank())
            for (String id : designIdsIn.split(","))
                if (!id.trim().isEmpty()) anchors.add(id.trim());
        if (anchors.isEmpty() && designAId != null && !designAId.isBlank())
            anchors.add(designAId.trim());

        Set<String> validDesignIds = null;
        if (!allAvailable && !anchors.isEmpty())
        {
            for (String anchorId : anchors)
            {
                Set<String> coracers = coRacingDesigns(anchorId);
                if (coracers == null) continue;
                if (validDesignIds == null) validDesignIds = new HashSet<>(coracers);
                else                        validDesignIds.retainAll(coracers);
            }
            if (validDesignIds != null) anchors.forEach(validDesignIds::remove);
        }

        final Set<String> finalValid = validDesignIds;
        List<Map<String, Object>> designs = cache.designDerived().values().stream()
            .filter(dd -> !store.isDesignExcluded(dd.design().id()))
            .filter(dd -> finalValid == null || finalValid.contains(dd.design().id()))
            .filter(dd -> lowerQ == null
                || dd.design().id().toLowerCase().contains(lowerQ)
                || dd.design().canonicalName().toLowerCase().contains(lowerQ))
            .sorted(Comparator.comparing(dd -> dd.design().canonicalName(),
                Comparator.nullsFirst(String.CASE_INSENSITIVE_ORDER)))
            .limit(200)
            .map(dd ->
            {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("id",            dd.design().id());
                m.put("canonicalName", dd.design().canonicalName());
                m.put("flags",         designFlags(dd.design().id(), null));
                ReferenceFactors rf = dd.referenceFactors();
                m.put("rfSpin",    rf != null ? factorMap(rf.spin())    : null);
                m.put("rfNonSpin", rf != null ? factorMap(rf.nonSpin()) : null);
                return m;
            })
            .collect(Collectors.toList());

        writeJson(resp, Map.of("designs", designs));
    }

    /**
     * GET /api/comparison/design-chart — returns elapsed-time ratio data for a design-vs-design
     * scatter chart.
     * <p>
     * Required params: {@code designAId} and {@code designBId}. For every race division where
     * at least one boat of each design finished, computes the median elapsed time of design-A
     * boats (y-axis) and design-B boats (x-axis), along with race/series metadata for hover
     * tooltips. Points are sorted by date. Also returns the spin/nonSpin RF for each design.
     * Returns 404 if either design ID is not in the cache.
     */
    private void handleDesignComparisonChart(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String designAId = req.getParameter("designAId");
        String designBId = req.getParameter("designBId");
        if (designAId == null || designBId == null) { resp.sendError(400); return; }
        designAId = designAId.trim();
        designBId = designBId.trim();

        DesignDerived dda = cache.designDerived().get(designAId);
        DesignDerived ddb = cache.designDerived().get(designBId);
        if (dda == null || ddb == null) { resp.sendError(404); return; }

        boolean includeModified = "true".equals(req.getParameter("includeModified"));
        Set<String> boatIdsA = designMembers(dda, includeModified);
        Set<String> boatIdsB = designMembers(ddb, includeModified);

        // Index each member boat's residuals by "raceId|divisionName" so every finisher can
        // be tagged with the variant it sailed. The frontend medians only the finishes of
        // each design's currently-selected variant.
        Map<String, Map<String, EntryResidual>> residualIndex = new HashMap<>();
        for (String bid : boatIdsA)
        {
            residualIndex.computeIfAbsent(bid, k -> indexResidualsByRaceDiv(cache.residualsByBoatId().get(k)));
        }
        for (String bid : boatIdsB)
        {
            residualIndex.computeIfAbsent(bid, k -> indexResidualsByRaceDiv(cache.residualsByBoatId().get(k)));
        }

        // Collect races from all boats of design A
        Set<String> racesToCheck = new HashSet<>();
        for (String bid : boatIdsA)
        {
            BoatDerived bd = cache.boatDerived().get(bid);
            if (bd != null) racesToCheck.addAll(bd.raceIds());
        }

        List<Map<String, Object>> points = new ArrayList<>();
        for (String raceId : racesToCheck)
        {
            Race race = store.races().get(raceId);
            if (race == null || race.divisions() == null) continue;

            for (var div : race.divisions())
            {
                String divKey = raceId + "|" + div.name();
                List<Map<String, Object>> aFinishers = new ArrayList<>();
                List<Map<String, Object>> bFinishers = new ArrayList<>();

                for (var f : div.finishers())
                {
                    if (f.elapsedTime() == null) continue;
                    boolean inA = boatIdsA.contains(f.boatId());
                    boolean inB = boatIdsB.contains(f.boatId());
                    if (!inA && !inB)
                        continue;

                    Map<String, EntryResidual> idx = residualIndex.get(f.boatId());
                    EntryResidual r = idx != null ? idx.get(divKey) : null;
                    // Designs have no two-handed RF — skip two-handed finishes (consistent
                    // with the design BCF chart). A missing residual defaults to spin.
                    if (r != null && r.twoHanded())
                        continue;
                    String variant = (r != null && r.nonSpinnaker()) ? "nonSpin" : "spin";

                    BoatDerived bd = derivedFor(f);
                    String name = enteredAs(f).name();

                    Map<String, Object> fm = new LinkedHashMap<>();
                    fm.put("elapsed", (double)f.elapsedTime().toSeconds());
                    fm.put("variant", variant);
                    fm.put("name", name);
                    if (inA)
                        aFinishers.add(fm);
                    if (inB)
                        bFinishers.add(fm);
                }

                if (aFinishers.isEmpty() || bFinishers.isEmpty())
                    continue;

                String seriesName = null;
                if (race.seriesIds() != null && !race.seriesIds().isEmpty())
                {
                    String seriesId = race.seriesIds().getFirst();
                    var club = store.clubs().get(race.clubId());
                    if (club != null && club.series() != null)
                        for (var s : club.series())
                            if (seriesId.equals(s.id())) { seriesName = s.name(); break; }
                    if (seriesName == null) seriesName = seriesId;
                }

                Map<String, Object> pt = new LinkedHashMap<>();
                pt.put("date",       race.date() != null ? race.date().toString() : null);
                pt.put("raceId",     raceId);
                pt.put("raceName",   raceName(race));
                pt.put("seriesName", seriesName);
                pt.put("division",   div.name());
                pt.put("aFinishers", aFinishers);
                pt.put("bFinishers", bFinishers);
                points.add(pt);
            }
        }

        points.sort(Comparator.comparing(m -> (String) m.get("date"),
            Comparator.nullsFirst(Comparator.naturalOrder())));

        ReferenceFactors rfA = dda.referenceFactors();
        ReferenceFactors rfB = ddb.referenceFactors();

        Map<String, Object> designA = new LinkedHashMap<>();
        designA.put("id",            designAId);
        designA.put("canonicalName", dda.design().canonicalName());
        designA.put("flags",         designFlags(designAId, null));
        designA.put("rfSpin",    rfA != null ? factorMap(rfA.spin())    : null);
        designA.put("rfNonSpin", rfA != null ? factorMap(rfA.nonSpin()) : null);

        Map<String, Object> designB = new LinkedHashMap<>();
        designB.put("id",            designBId);
        designB.put("canonicalName", ddb.design().canonicalName());
        designB.put("flags",         designFlags(designBId, null));
        designB.put("rfSpin",    rfB != null ? factorMap(rfB.spin())    : null);
        designB.put("rfNonSpin", rfB != null ? factorMap(rfB.nonSpin()) : null);

        writeJson(resp, Map.of("designA", designA, "designB", designB, "points", points));
    }

    /**
     * Index a per-boat residual list by "raceId|divisionName" so points can pull the
     * boat's variant flags for a specific race/division. Tolerates null/empty input.
     */
    private static Map<String, EntryResidual> indexResidualsByRaceDiv(List<EntryResidual> residuals)
    {
        if (residuals == null || residuals.isEmpty())
            return Map.of();
        Map<String, EntryResidual> m = new HashMap<>();
        for (EntryResidual r : residuals)
        {
            m.put(r.raceId() + "|" + r.divisionName(), r);
        }
        return m;
    }

    /**
     * GET /api/comparison/elapsed-chart — returns pairwise elapsed-time comparison data for two boats.
     * <p>
     * Required params: {@code boatAId} and {@code boatBId}. For each race division in which both
     * boats recorded an elapsed time, emits a point with {@code x} = boat B elapsed seconds and
     * {@code y} = boat A elapsed seconds, plus race metadata. Also returns each boat's PF and RF
     * factors for use as reference lines. Used by the pairwise elapsed-time scatter charts on the
     * boat comparison page.
     */
    private void handleElapsedComparisonChart(HttpServletRequest req, HttpServletResponse resp) throws IOException
    {
        String boatAId = req.getParameter("boatAId");
        String boatBId = req.getParameter("boatBId");
        if (boatAId == null || boatBId == null) { resp.sendError(400); return; }
        boatAId = boatAId.trim();
        boatBId = boatBId.trim();

        BoatDerived bda = cache.boatDerived().get(boatAId);
        BoatDerived bdb = cache.boatDerived().get(boatBId);
        if (bda == null || bdb == null) { resp.sendError(404);
            return;
        }

        // Index per-boat EntryResiduals by "raceId|divisionName" so each point can carry
        // the variant each boat sailed in that race-division. The frontend filters by
        // each boat's current calculator variant, so missing residual data leaves the
        // flags defaulting to spin and the point may or may not match the filter.
        Map<String, EntryResidual> residualsA = indexResidualsByRaceDiv(cache.residualsByBoatId().get(boatAId));
        Map<String, EntryResidual> residualsB = indexResidualsByRaceDiv(cache.residualsByBoatId().get(boatBId));

        // Collect races where boat A competed, then look for boat B in the same division
        Set<String> racesA = bda.raceIds() != null ? bda.raceIds() : Set.of();

        List<Map<String, Object>> points = new ArrayList<>();
        for (String raceId : racesA)
        {
            Race race = store.races().get(raceId);
            if (race == null || race.divisions() == null) continue;

            for (var div : race.divisions())
            {
                Double aElapsed = null, bElapsed = null;
                for (var f : div.finishers())
                {
                    if (f.elapsedTime() == null) continue;
                    if (f.boatId().equals(boatAId)) aElapsed = (double) f.elapsedTime().toSeconds();
                    if (f.boatId().equals(boatBId)) bElapsed = (double) f.elapsedTime().toSeconds();
                }
                if (aElapsed == null || bElapsed == null) continue;

                String seriesName = null;
                if (race.seriesIds() != null && !race.seriesIds().isEmpty())
                {
                    String seriesId = race.seriesIds().getFirst();
                    var club = store.clubs().get(race.clubId());
                    if (club != null && club.series() != null)
                        for (var s : club.series())
                            if (seriesId.equals(s.id())) { seriesName = s.name(); break; }
                    if (seriesName == null) seriesName = seriesId;
                }

                String key = raceId + "|" + div.name();
                EntryResidual rA = residualsA.get(key);
                EntryResidual rB = residualsB.get(key);

                Map<String, Object> pt = new LinkedHashMap<>();
                pt.put("x",          bElapsed);
                pt.put("y",          aElapsed);
                pt.put("date",       race.date() != null ? race.date().toString() : null);
                pt.put("raceId",     raceId);
                pt.put("raceName",   raceName(race));
                pt.put("seriesName", seriesName);
                pt.put("division",   div.name());
                pt.put("aNonSpinnaker", rA != null && rA.nonSpinnaker());
                pt.put("aTwoHanded", rA != null && rA.twoHanded());
                pt.put("bNonSpinnaker", rB != null && rB.nonSpinnaker());
                pt.put("bTwoHanded", rB != null && rB.twoHanded());
                points.add(pt);
            }
        }

        points.sort(Comparator.comparing(m -> (String) m.get("date"),
            Comparator.nullsFirst(Comparator.naturalOrder())));

        ReferenceFactors rfA = bda.referenceFactors();
        ReferenceFactors rfB = bdb.referenceFactors();
        BoatPf pfA = bda.pf();
        BoatPf pfB = bdb.pf();

        Map<String, Object> boatAMap = new LinkedHashMap<>();
        boatAMap.put("id",         boatAId);
        boatAMap.put("name",       bda.boat().name());
        boatAMap.put("sailNumber", bda.boat().sailNumber());
        boatAMap.put("rfSpin",     rfA != null ? factorMap(rfA.spin())    : null);
        boatAMap.put("rfNonSpin",  rfA != null ? factorMap(rfA.nonSpin()) : null);
        boatAMap.put("pfSpin",      pfA != null ? factorMap(pfA.spin())      : null);
        boatAMap.put("pfNonSpin",   pfA != null ? factorMap(pfA.nonSpin())   : null);
        boatAMap.put("pfTwoHanded", pfA != null ? factorMap(pfA.twoHanded()) : null);

        Map<String, Object> boatBMap = new LinkedHashMap<>();
        boatBMap.put("id",         boatBId);
        boatBMap.put("name",       bdb.boat().name());
        boatBMap.put("sailNumber", bdb.boat().sailNumber());
        boatBMap.put("rfSpin",     rfB != null ? factorMap(rfB.spin())    : null);
        boatBMap.put("rfNonSpin",  rfB != null ? factorMap(rfB.nonSpin()) : null);
        boatBMap.put("pfSpin",      pfB != null ? factorMap(pfB.spin())      : null);
        boatBMap.put("pfNonSpin",   pfB != null ? factorMap(pfB.nonSpin())   : null);
        boatBMap.put("pfTwoHanded", pfB != null ? factorMap(pfB.twoHanded()) : null);

        writeJson(resp, Map.of("boatA", boatAMap, "boatB", boatBMap, "points", points));
    }

    /** Mirrors {@link WriteAuthFilter}: only editors (see {@link Access#isEditor}) count as authenticated. */
    private boolean isAuthenticated(HttpServletRequest req)
    {
        return Access.isEditor(req, authConfig);
    }

}
