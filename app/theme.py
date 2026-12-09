"""Chart colors and the Plotly template, shared with the production app.

The categorical order (BLUE, TEAL, ORANGE, VIOLET) passes the dataviz
validator on white: lightness band, chroma floor, colorblind separation
(worst adjacent pair ΔE 12.5) and 3:1 contrast.
"""
import plotly.graph_objects as go
import plotly.io as pio

BLUE = "#1D4ED8"
TEAL = "#0D9488"
ORANGE = "#D97706"
VIOLET = "#7C3AED"
AMBER = "#B45309"     # thresholds and floors
SLATE = "#64748B"
GRID = "#E5E9F0"
TEXT = "#0F172A"
MUTED = "#475569"

# Color follows the entity: each spend kind keeps its color in every chart.
SPEND_KIND_COLORS = {"Bill": BLUE, "Need": TEAL, "Want": ORANGE, "Warning sign": VIOLET}

pio.templates["homebook"] = go.layout.Template(
    layout=go.Layout(
        font=dict(family="Inter, -apple-system, Segoe UI, Roboto, sans-serif", size=13, color=TEXT),
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        colorway=[BLUE, TEAL, ORANGE, VIOLET],
        xaxis=dict(showgrid=False, linecolor="#CBD5E1", ticks="outside", tickcolor="#CBD5E1",
                   tickfont=dict(color=MUTED), zeroline=False),
        yaxis=dict(gridcolor=GRID, linecolor="#CBD5E1", tickfont=dict(color=MUTED), zeroline=False),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0,
                    bgcolor="rgba(0,0,0,0)", font=dict(color=MUTED)),
        hoverlabel=dict(bgcolor="#FFFFFF", bordercolor="#CBD5E1", font=dict(color=TEXT)),
        margin=dict(l=8, r=8, t=36, b=8),
    )
)
TEMPLATE = "plotly_white+homebook"
