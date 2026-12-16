"""
Exports a formatted multi-sheet Excel workbook with 1927 baseball stats —
one sheet per team for the top 4 finishers in each league.

output/1927_baseball.parquet is included in the repo — run directly.
prep_1927_data.py is provided if you need to rebuild it from the Lahman CSV files.

Key techniques shown:
  - Named styles applied to column ranges and alternating row stripes
  - Merged group-header row (group_label) labelling Demographics / Batting / Fielding
  - Auto-rotating headers for narrow stat columns (header_auto_rotate)
  - Conditional per-cell style via a callable (home_runs >= 15 → alert_style)
  - Overlapping column rules that compose: range sets background, sub-range adds
    number format without losing the background color
  - Column comment on the Fielding Pct header cell
  - Hidden column (team_name used for filtering, not shown in the sheet)
  - Different formatting applied per sheet
  - Writer-level headers= replacing underscores with spaces for display labels;
    column rules still match on column names, not display labels
  - Column rules written with normalized names: the data's original names are
    capitalized ('Pos', 'Games_Played'), and rules like 'pos:weight' and
    'games_played:slugging_pct' match their normalized forms ('pos',
    'games_played'). Original names work too ('Pos:Weight'); matching is
    case-sensitive, so a pattern must be one form or the other.
"""

import copy
import dbtk
import polars as pl
from pathlib import Path

DATA_FILE = Path(__file__).parent / 'output' / '1927_baseball.parquet'
OUT_FILE  = Path(__file__).parent / 'output' / 'MLB-1927.xlsx'
AMERICAN_LEAGUE = ['Detroit Tigers', 'New York Yankees', 'Philadelphia Athletics', 'Washington Senators']
NATIONAL_LEAGUE = ['Chicago Cubs', 'New York Giants', 'Pittsburgh Pirates', 'St. Louis Cardinals']

"""Columns (original names; the rules below use their normalized, lowercase forms):
Name, Pos, Bats, Throws, Age, Birth_Year, Birth_City, Birth_State, Birth_Country, Height, Weight, Games_Played,
At_Bats, Runs, Hits, Doubles, Triples, Home_Runs, Runs_Batted_In, Walks, Strikeouts, Batting_Avg, On_Base_Pct,
Slugging_Pct, Putouts, Assists, Errors, Double_Plays, Fielding_Pct, team_name
"""

al_fmt = {
    'styles': {
        'demo_al_style':  {'bg_color': '#C2E6F6'},  # light blue background for American League
        'demo_nl_style':  {'bg_color': '#F9E3DE'},  # light red background for National League
        'batting_style':  {'bg_color': '#D3F5C1'},  # light green background
        'fielding_style': {'bg_color': '#F5ECC1'},  # light orange background
        'alert_style':    {'bg_color': '#E9B47A'},  # orange background for alerts
        'stripe_style':   {'bg_color': '#DDDDDD'},  # light gray background for row striping
    },
    'columns': {
        'pos:weight':  {'style': 'demo_al_style',     'group_label': 'Demographics'},
        'pos':         {'filter': 1},
        'games_played:slugging_pct': {'style': 'batting_style', 'group_label': 'Batting',
                        'width': 5, 'header_style': 'header_vert_style'},
        'putouts:fielding_pct': {'style': 'fielding_style', 'group_label': 'Fielding',
                        'width': 5, 'header_style': 'header_vert_style'},
        'home_runs':   {'conditional_style': lambda rec: 'alert_style' if rec.home_runs >= 15 else None},
        'batting_avg:slugging_pct':     {'style': {'number_format': '0.000'}, 'width': 7},
        'fielding_pct': {'style': {'number_format': '0.000'}, 'width': 7,
                         'comment': 'Putouts + Assists / total chances'},
        'team_name': {'hidden': 1}             # Hide team_name (sheet name is team_name, column not needed)
    },
    'rows': {
        'data': {'odd': {'style': 'stripe_style'}},
    },
    'freeze':              'B3',                # Freeze so player name and headers are always visible
    'min_column_width':    4,                   # Decrease min column width from 6 to 4
    'header_auto_rotate':  {'min_length': 4},   # Turns on header rotations if header > 4 and header / data ratio > 1.5 (default)
    'tab_color' :  '#8BB4C6'                    # Light blue tabs for American League
}

if __name__ == '__main__':
    all_data = pl.read_parquet(DATA_FILE)
    # swap out tab color and demographic style for the national league
    nl_fmt = copy.deepcopy(al_fmt)
    nl_fmt['tab_color'] = '#E0BDB5'
    nl_fmt['columns']['pos:weight']['style'] = 'demo_nl_style'
    # replace _'s in headers for a more readable display
    columns = [col.replace('_', ' ') for col in all_data.columns]
    # The American League format (al_fmt) will be the default if not overridden in write_batch
    with dbtk.writers.ExcelWriter(None, OUT_FILE, headers=columns, formatting=al_fmt) as writer:
        for team_name in AMERICAN_LEAGUE + NATIONAL_LEAGUE:
            team_df = all_data.filter(pl.col('team_name') == team_name)
            reader  = dbtk.readers.DataFrameReader(team_df, add_row_num=False)
            # Pass None to re-use the writer's default; formatting= in write_batch() never persists
            fmt = nl_fmt if team_name in NATIONAL_LEAGUE else None
            writer.write_batch(reader, sheet_name=team_name, formatting=fmt)
            print(f"  {team_name}")
    print(f"\nSaved → {OUT_FILE}")
