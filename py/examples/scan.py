# %%
import jpk_reader_rs as jpk
import plotly.express as px

DATA_PATH = "../../data/jpk/01.jpk"
# %%
scan = jpk.scan.load(DATA_PATH)
img = scan.data
# %%
grid = scan.metadata.grid
height = img["height"].to_numpy().reshape(grid.j_length, grid.i_length)
unit = scan.channel_metadata["height"].default_calibration_slot().unit
px.imshow(height, labels={"color": f"Height [{unit}]"})
# %%
