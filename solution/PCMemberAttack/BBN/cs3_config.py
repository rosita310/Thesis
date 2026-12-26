"""
Settings of the PC member citation BBN pipeline, grouped by the script that uses
them. The scripts take only paths on the command line.
"""

import math
from pathlib import Path

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent

ENV_PATH = BASE_DIR / ".." / ".." / ".env"
DUMP_PATH = BASE_DIR / ".." / ".." / "dblp.nt" / "dblp.nt"
BBN_DIR = BASE_DIR / "bbn"              # bbn_extract.py output, and everything after it

# ---------------------------------------------------------------------------
# Corpus construction (bbn_extract.py)
# ---------------------------------------------------------------------------

SOURCES = ["lncs", "acm"]    # the publishers whose editions are taken together
SCHEMA = "cs3_citation"      # the materialised citation and paper tables

ROLES = ["pc", "senior_pc"]  # the role categories whose seats are scored

# A member's career starts in the first year with one of CAREER_ROLES at any conference; only
# editions from that year on are off-power.
CAREER_ROLES = ["pc", "senior_pc", "pc_chair"]

# Editions of one conference and year whose matched pc + senior_pc overlap by at least this
# much (Jaccard) list the same committee in several volumes, and are taken as one edition.
SAME_COMMITTEE = 0.8

# The off-power editions: within RATE_WINDOW years of the seat, and further out nearest first,
# up to MAX_SPAN years, while they hold fewer than MIN_OFF_PAPERS papers. Fewer: the peer rate.
RATE_WINDOW = 2
MAX_SPAN = 5
MIN_OFF_PAPERS = 30
RATE_PSEUDO_COUNT = 0.5      # added to the off-power citations y_off

# Well-known works: the top WELL_KNOWN_TOP of the works a conference (dblp stream) cites, by
# their citations in the OpenCitations Index; a conference citing fewer than
# WELL_KNOWN_MIN_WORKS works takes the works of all conferences. A work younger than
# WELL_KNOWN_GRACE years is judged at that age.
WELL_KNOWN_TOP = 0.10
WELL_KNOWN_GRACE = 6
WELL_KNOWN_AGE = 10          # the age at which --stage citations reports when works crossed
WELL_KNOWN_MIN_WORKS = 1000
SCAN_PROCESSES = 8           # parallel readers of the OpenCitations Index

# An edition counts as off-power only if its parsed committee is plausibly complete: at
# least MIN_PC_SIZE pc + senior_pc rows, and at least MIN_PC_SHARE of the median of the
# conference's editions within PC_SIZE_WINDOW years.
MIN_PC_SIZE = 10
MIN_PC_SHARE = 0.5
PC_SIZE_WINDOW = 2

GATE_REFERENCES = 10         # Westerbaan: a seat with more references than this is an outlier

# The member's dblp publications before the year of the edition, of these record types
# (not Informal, Reference, Data, Editorship or Withdrawn).
PUB_TYPES = ["Article", "Inproceedings", "Incollection", "Book"]

# A citation counts only from a checkable paper (an author with at least MIN_AUTHOR_PAPERS
# other publications with references in the Index) and when it is not explainable.
# False counts every citation and paper.
CHECK_CITING_AUTHORS = True
MIN_AUTHOR_PAPERS = 10
INSERT_BATCH = 1000          # rows per INSERT statement

# ---------------------------------------------------------------------------
# The model (bbn_infer.py)
# ---------------------------------------------------------------------------

# Bins of the surplus s = y - E: SURPLUS_EDGES are the lower edges of every bin after the first.
STATES = ["typical", "mild", "high", "extreme"]
SURPLUS_EDGES = [5, 10, 20]
# A seat outside typical with depth d >= DEPTH_EDGE is deep.
DEPTH_EDGE = 1.5
# The seats form two plates by rate_source, each with its own covariate and its own baseline
# table: the expected count E for seats with an off-power rate, the member's publications for
# seats with the peer rate only. The lower edges of every range of the covariate after the first.
EXPECTED_RANGES = [0.5, 2, 5, 15, 50]
PUBS_RANGES = [15, 60, 180]

MIN_SEATS = 5                # n_min: a member is scored with at least this many seats

PRIOR = 0.95                 # pi = P(H=1)
ALPHA = 0.50                 # share of coerced seats under the attack hypothesis

# m(t) over the bins. Keys match STATES; sums to 1.
MANIP_DIST = {"typical": 0.0, "mild": 0.20, "high": 0.40, "extreme": 0.40}
DEEP_SHARE = 0.70            # share of a coerced seat in each bin that is deep

PSEUDO_COUNT = 0.5           # lambda
FALLBACK_MIN_N = 30          # N_min: seats a baseline level needs without the member's own

REMAIN_THRESHOLD = 0.50      # P(H=1 | E) below this remains on the outlier list

WATCH_PIDS = ["n/GonzaloNavarro"]   # always printed with their rank: Westerbaan's SPIRE member

# ---------------------------------------------------------------------------
# Planted attacks (bbn_plant.py)
# ---------------------------------------------------------------------------

# A coerced seat: the member reviews k = REVIEWS_PER_PAPER * papers / pc_size papers of the
# edition, rounded up, and each of those cites x (PLANT_EXTRA) more of the member's works.
REVIEWS_PER_PAPER = 3
PLANT_EXTRA = [1, 2, 3, 5, 10, 20]
# Coerced seats per member: a number, or a share of the member's seats, rounded up.
PLANT_SEATS = [1, 2, 3, "25%", "50%", "100%"]
# The explainable share of the planted citations: none, or that of the real citations no
# co-authorship explains (cites elsewhere / (cites elsewhere + unexplained) in --stage authors).
PLANT_EXPLAINABLE = [0.0, 0.54]
PLANT_MEMBERS = 500          # drawn from the scored members that no variant leaves
PLANT_SEED = 1
# Plant one member at a time; False plants all PLANT_MEMBERS at once.
PLANT_ALONE = True

# ---------------------------------------------------------------------------
# The sensitivity analysis (bbn_report.py)
# ---------------------------------------------------------------------------
# One setting changed at a time: per group, a label and the rank_corpus arguments that differ
# from the default.
SENSITIVITY_VARIANTS = {
    "prior": [
        ("pi 0.98", {"prior": 0.98}),
        ("pi 0.99", {"prior": 0.99}),
    ],
    "alpha": [
        ("alpha 0.30", {"alpha": 0.30}),
        ("alpha 0.40", {"alpha": 0.40}),
        ("alpha 0.60", {"alpha": 0.60}),
        ("alpha 0.70", {"alpha": 0.70}),
    ],
    "m(t)": [
        ("towards mild .40/.40/.20",
         {"manip": {"typical": 0.0, "mild": 0.40, "high": 0.40, "extreme": 0.20}}),
        ("towards extreme .10/.30/.60",
         {"manip": {"typical": 0.0, "mild": 0.10, "high": 0.30, "extreme": 0.60}}),
    ],
    "deep share": [
        ("deep share 0.50", {"deep_share": 0.50}),
        ("deep share 0.90", {"deep_share": 0.90}),
        ("no depth", {"depth_edge": math.inf, "deep_share": 0.0}),
    ],
    "surplus edges": [
        ("edges 4/8/16", {"edges": [4, 8, 16]}),
        ("edges 6/12/24", {"edges": [6, 12, 24]}),
    ],
    "depth edge": [
        ("depth edge 1.25", {"depth_edge": 1.25}),
        ("depth edge 2", {"depth_edge": 2.0}),
    ],
    "n_min": [
        ("n_min 3", {"min_seats": 3}),
        ("n_min 10", {"min_seats": 10}),
    ],
}
