"""
Settings of the co-author-editor BBN pipeline, grouped by the script that uses
them. The scripts take only paths on the command line.
"""

from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent

ENV_PATH = BASE_DIR / ".." / ".." / ".env"
DUMP_PATH = BASE_DIR / ".." / ".." / "dblp.nt" / "dblp.nt"

REPORTS_DIR = BASE_DIR / "reports"      # dblp_extract.py output: extract/ + the journal mapping
BBN_DIR = BASE_DIR / "bbn"              # bbn_extract.py output, and everything after it

# The database schemas holding front matter (front_matter_issues + front_matter_board).
PUBLISHERS = ["acm", "ieee"]

# ---------------------------------------------------------------------------
# Corpus construction (bbn_extract.py)
# ---------------------------------------------------------------------------

# Bands of shared papers outside the edited journal; one collaboration class t per band.
OUTSIDE_BANDS = [1, 4]                   # inclusive upper edges: 1 | 2-4 | 5+
OUTSIDE_CLASSES = ["outside_1", "outside_2_4", "outside_5plus"]
CLASSES = ["outside_5plus", "outside_2_4", "outside_1", "repeated", "single"]

REPEATED_MIN = 2             # R_min: shared papers inside the journal for `repeated`
JUNIOR_MAX_PUBS = 10         # career stage: `junior` up to this many publications
COAUTHOR_MIN_PUBS = 4        # co-authors with fewer publications are left out, like board peers

MAX_AUTHORS = 40             # papers with more authors are left out of the networks

# ---------------------------------------------------------------------------
# The model (bbn_infer.py)
# ---------------------------------------------------------------------------

PRIOR = 0.95                 # pi = P(H=1)
ALPHA = 0.50                 # alpha: the coerced share of an attacking editor's paper count

# m(t): the class distribution of a coerced co-authorship. Keys match CLASSES; sums to 1.
MANIP_DIST = {"outside_5plus": 0.0, "outside_2_4": 0.05, "outside_1": 0.10,
              "repeated": 0.15, "single": 0.70}

PSEUDO_COUNT = 0.5           # lambda: added to every bin of every baseline distribution
FALLBACK_MIN_N = 30.0        # N_min: the paper count a fallback level needs; also the
                             # collaborators a co-author needs for the single habit

# rec_i = 1 from this first shared year on (the dblp dump is of June 2026). None: no split.
RECENT_FROM = 2025

CONDITION_ON_CAREER_STAGE = False   # also condition the baseline distribution on career stage
INOUT_GATE = True            # rank only editors who pass Westerbaan's in/out gate (fig. 8.7, x > y)
MIN_OWN_JOURNAL_PAPERS = 5   # n_min
REMAIN_THRESHOLD = 0.50      # P(H=1 | E) below this remains on the outlier list

# ---------------------------------------------------------------------------
# The report (bbn_report.py)
# ---------------------------------------------------------------------------

ALPHA_SWEEP = [0.30, 0.40, 0.50, 0.60, 0.70]
PRIOR_SWEEP = [0.99, 0.98, 0.95, 0.90, 0.80]

# Alternative shapes for m(t).
MANIP_SWEEP = {
    "default":          dict(MANIP_DIST),
    "without outside":  {"outside_5plus": 0.0, "outside_2_4": 0.0, "outside_1": 0.0,
                         "repeated": 0.15, "single": 0.85},
    "towards single":   {"outside_5plus": 0.0, "outside_2_4": 0.02, "outside_1": 0.08,
                         "repeated": 0.05, "single": 0.85},
    "towards repeated": {"outside_5plus": 0.0, "outside_2_4": 0.05, "outside_1": 0.15,
                         "repeated": 0.40, "single": 0.40},
}

REPEATED_SWEEP = [2, 3, 4]
COAUTHOR_MIN_PUBS_SWEEP = [1, 2, 4, 6]
RECENT_FROM_SWEEP = [None, 2024, 2025, 2026]
OUTSIDE_READINGS = ["any", "strict"]   # strict: a venue the editor also edits is not outside

# The collaborators a co-author needs for the single habit; the model uses FALLBACK_MIN_N.
HABIT_MIN_SWEEP = [10, 30, 50]
# Bins of the habit ratio rho_i for the calibration table.
HABIT_RATIO_BINS = [0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 2.0]   # upper edges, exclusive

MIN_CONTROL_COAUTHORSHIPS = 3   # pre-board co-authorships needed for a per-editor comparison

# Entry conditions: other values of n_min.
MIN_RECORD_SWEEP = [1, 3, 5, 10]

# The head of the ranking: editors counted below these P(H=1 | E), and below PRIOR.
HEAD_P_LEVELS = [0.50, 0.90]

# ---------------------------------------------------------------------------
# The placebo (bbn_placebo.py)
# ---------------------------------------------------------------------------

PLACEBO_SAMPLES = 50_000     # Monte-Carlo draws per editor
PLACEBO_SEED = 3             # each editor's draws are seeded from this and their id
PLACEBO_RECORD_BANDS = [2, 10, 50, 200]   # publication-count bands for matched stand-ins
PATTERN_MIN_COLLABS = 5      # a partner with fewer collaborators has no pattern to rank into
PATTERN_NETWORK_BANDS = [20, 60, 150]   # collaborator-count bands for similar-size stand-ins

# ---------------------------------------------------------------------------
# Planted attacks (bbn_plant.py)
# ---------------------------------------------------------------------------

PLANT_RECORDS = [15, 30]            # papers in the journal they edit
PLANT_SHARES = [1 / 3, 1 / 2, 2 / 3]   # the coerced share of those papers
PLANT_COAUTHORS = 3                 # co-authors per coerced paper
# profile -> the label its draws are seeded with
PLANT_PROFILES = {"single": "one-off", "repeated": "standing",
                  "half single, half repeated": "both"}
PLANT_BOARDS = [1, 2]               # boards the single profile is spread over
PLANT_DRAWS = 20                    # fake editors per journal and kind
PLANT_SEED = 7
