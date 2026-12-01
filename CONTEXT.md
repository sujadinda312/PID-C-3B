# Open-Field Irrigation

This glossary defines the domain language used by the open-field irrigation project so all components describe the same agricultural concepts.

## Language

**Irrigation block**:
A distinct cultivated area managed as one irrigation unit and assigned one valve. In telemetry, its identifier is represented by a `BLK-xx` zone ID.
_Avoid_: generic “zone” when referring specifically to a cultivated block.

**Weather area**:
A group of irrigation blocks represented by one weather station; one weather area may supply weather observations to several blocks.
_Avoid_: irrigation block.

**Soil profile**:
The condition of soil at different depths, represented by soil measurements associated with a depth such as 10, 30, or 60 cm.
_Avoid_: one blended soil reading when depth matters.

**Volumetric water content (VWC)**:
The volume of water in a given volume of soil, expressed here as a percentage.
_Avoid_: relative humidity (which describes air, not soil).

**Reference evapotranspiration (ET0)**:
The atmospheric water demand estimated for a reference surface, independent of the selected crop.
_Avoid_: crop evapotranspiration.

**Crop evapotranspiration (ETc)**:
The estimated water demand of the selected crop after applying a crop coefficient to ET0.
_Avoid_: ET0 when referring to crop-specific demand.

**Water deficit**:
The modeled amount of crop water demand not yet replaced by rainfall or irrigation, expressed as an equivalent water depth.
_Avoid_: soil moisture percentage; they are different measurements.

**Irrigation recommendation**:
A proposed amount of water for an irrigation block based on its modeled water deficit; it is not itself proof that water was delivered.
_Avoid_: actual irrigation.

**Irrigation cycle**:
One simulated valve-opening period that delivers a measurable amount of water toward a recommendation.
_Avoid_: recommendation when referring to delivered water.

**Actual irrigation**:
Water delivered to a block, estimated from measured valve flow over time and distinct from the recommended volume.
_Avoid_: planned volume.
