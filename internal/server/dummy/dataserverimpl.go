// Package dummy provides a fake implementation of the QuartzAPIClient.
// All data returned is simulated on the fly and has no logical bearing between requests.
// Useful for quickly building new clients.
//
// The generated irradience data is based on the formulas and concepts from
// the lecture notes "Basics In Solar Radiation At Earth Surface" [1] and the book
// "Fundamentals Of Solar Radiation" (ISBN 978-0-367-72592-1) [2], both by Lucian Wald.
//
// Functions requiring the True Solar Time will have `tst` as a parameter.
package dummy

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/openclimatefix/data-platform/internal/gen/ocf/dp"
)

// --- Reuseable Functions for route logic --------------------------------------------------------

type lnglat struct {
	lonDegs float64
	latDegs float64
}

func randomUkLngLat() lnglat {
	return lnglat{
		lonDegs: rand.Float64()*5 - 3,
		latDegs: rand.Float64()*5 + 50,
	}
}

func (l lnglat) latRads() float64 {
	return l.latDegs * math.Pi / 180.0
}

type SolarData struct {
	timeUtc time.Time
	timeMst time.Time
	timeTst time.Time
	// eotCorrection is the equation of time in hours.
	eotCorrection time.Duration
	// angleDayRadians is the angle formed by the sun/earth line
	// on the given day of the year, and on the 1st of January of the same year.
	angleDayRadians float64
	// hourAngleRadians is the angular arc definiting the position of the sun in it's
	// apparent path across the sky. It is zero at solar noon, negative in the morning,
	// and positive in the afternoon.
	hourAngleRadians float64
	// declinationRadians is the solar declination angle in radians.
	declinationRadians            float64
	zenithRadians                 float64
	azimuthRadians                float64
	extraterrestrialIrradianceMax float64
	extraterrestrialIrradiance    float64
	sunriseTimeTst                time.Time
	sunsetTimeTst                 time.Time
	sunriseTimeMst                time.Time
	sunsetTimeMst                 time.Time
	sunriseTimeUtc                time.Time
	sunsetTimeUtc                 time.Time
	daylengthHours                float64
}

func (sd SolarData) normalizedIrradiance() float64 {
	return sd.extraterrestrialIrradiance / sd.extraterrestrialIrradianceMax
}

// determineIrradiance calculates various solar parameters for the given time and location,
// according to the geometries of the earth-sun system at the given input time.
func determineIrradiance(t time.Time, p lnglat) SolarData {
	sd := SolarData{timeUtc: t}
	yearDay := float64(t.YearDay()) + float64(t.Hour())/24.0 + float64(t.Minute())/1440.0

	// 1. Determine True Solar Time (T_TST) at the given longitude.
	//
	// True Solar Time is defined as being 12:00PM when the sun is at it's highest point in the sky.
	// This depends on the longitude, and differs from the Mean Solar Time because of the change in
	// orbital speed of the earth in its elliptical orbit around the sun. It is also referred to as
	// the Local Apparent Time [2](section 2.5,2.6).
	//
	// It is calculated by correcting the UTC time for the longitude to find the Mean Solar Time (T_MST),
	// and then correcting that for the equation of time (EOT) to find the True Solar Time (T_TST).
	sd.angleDayRadians = (2 * math.Pi / 365.2422) * yearDay

	lonCorrection := time.Duration((p.lonDegs * 24.0 / 360.0) * float64(time.Hour))

	sd.timeMst = t.UTC().Add(lonCorrection)
	sd.eotCorrection = time.Duration((-0.128*math.Sin(sd.angleDayRadians-0.04887) -
		0.165*math.Sin(2*sd.angleDayRadians+0.34383)) *
		float64(time.Hour))
	sd.timeTst = sd.timeMst.Add(sd.eotCorrection)

	// 2. Determine solar declination for the given day of the year.
	//
	// Solar declination is the angle between the equatorial plane and the direction to the sun.
	// It is positive between the equinoxes of March and September, and negative elsewise [2](section 1.3).
	//
	// It is calculated via the angle formed by the sun–Earth line for a given day and that
	// for the day of the March equinox.
	num_0 := 79.3946 + (0.2422 * float64(t.Year()-1957)) - float64((t.Year()-1957)/4)
	ω_day := (2 * math.Pi / 365.2422) * (yearDay - num_0)

	sd.declinationRadians = 0.0064979 + 0.4059059*math.Sin(ω_day) + 0.0020054*math.Sin(2*ω_day) +
		-0.0029880*math.Sin(
			3*ω_day,
		) + -0.0132296*math.Cos(ω_day) + 0.0063809*math.Cos(2*ω_day) + 0.0003508*math.Cos(3*ω_day)

	// 3. Determine the solar zenith and azimuthal angles at the True Solar Time.
	//
	// The solar zenithal angle is the angle formed by the direction of the sun and the local vertical.
	// The solar azimuthal angle defines the angle formed by the projection of the direction of the sun
	// on the horizontal plane and the north. [2](section 2.1).
	//
	// They are calculated based on the solar declination on the given day, and the sun's position
	// along it's apparent path across the sky (the hour angle).
	// The solar azimuth is unknown - but set to pi by convention - when the declination is 0.
	tstHour := float64(
		sd.timeTst.Hour(),
	) + float64(
		sd.timeTst.Minute(),
	)/60.0 + float64(
		sd.timeTst.Second(),
	)/3600.0

	sd.hourAngleRadians = (math.Pi / 12) * (tstHour - 12.0)
	sd.zenithRadians = math.Acos(
		(math.Sin(p.latRads()) * math.Sin(sd.declinationRadians)) +
			(math.Cos(p.latRads()) * math.Cos(sd.declinationRadians) * math.Cos(sd.hourAngleRadians)),
	)

	theta_prime := (math.Sin(sd.declinationRadians)*math.Cos(p.latRads()) -
		math.Cos(sd.declinationRadians)*math.Sin(p.latRads())*math.Cos(sd.hourAngleRadians)) / math.Sin(sd.zenithRadians)
	if math.Sin(sd.hourAngleRadians) <= 0 { // Morning
		sd.azimuthRadians = math.Acos(theta_prime)
	} else { // Evening
		sd.azimuthRadians = 2*math.Pi - math.Acos(theta_prime)
	}

	// 4. Determine the local daylength and the sunrise/sunset times.
	//
	// These are calculated based on finding the hour angle at sunset,
	// when the solar declination is 0 and the solar zenithal angle is pi/2.
	var sunsetHourAngle float64

	switch {
	case p.latRads() == math.Pi/2 && sd.declinationRadians > 0:
		sunsetHourAngle = math.Pi
	case p.latRads() == math.Pi/2 && sd.declinationRadians <= 0:
		sunsetHourAngle = 0
	case p.latRads() == -math.Pi/2 && sd.declinationRadians > 0:
		sunsetHourAngle = 0
	case p.latRads() == -math.Pi/2 && sd.declinationRadians <= 0:
		sunsetHourAngle = math.Pi
	case -1*math.Tan(p.latRads())*math.Tan(sd.declinationRadians) >= 1:
		sunsetHourAngle = 0
	case -1*math.Tan(p.latRads())*math.Tan(sd.declinationRadians) <= -1:
		sunsetHourAngle = math.Pi
	default:
		// There is actually an error in my edition of the book here, so far as I can tell:
		// it should be acos, but the book has cos printed.
		sunsetHourAngle = math.Acos(-1 * math.Tan(p.latRads()) * math.Tan(sd.declinationRadians))
	}

	sunriseHour := 12.0 * (1.0 - (sunsetHourAngle / math.Pi))
	sunsetHour := 12.0 * (1.0 + (sunsetHourAngle / math.Pi))

	sd.sunriseTimeTst = sd.timeTst.Truncate(24 * time.Hour).
		Add(time.Duration(sunriseHour * float64(time.Hour)))
	sd.sunsetTimeTst = sd.timeTst.Truncate(24 * time.Hour).
		Add(time.Duration(sunsetHour * float64(time.Hour)))
	sd.sunriseTimeMst = sd.sunriseTimeTst.Add(-sd.eotCorrection)
	sd.sunsetTimeMst = sd.sunsetTimeTst.Add(-sd.eotCorrection)
	sd.sunriseTimeUtc = sd.sunriseTimeMst.Add(-lonCorrection)
	sd.sunsetTimeUtc = sd.sunsetTimeMst.Add(-lonCorrection)
	sd.daylengthHours = (sunsetHour - sunriseHour)

	// 5. Determine the Extraterrestrial Irradiation.
	//
	// Extraterrestrial irradiation is the irradiation on a horizontal plane
	// at the top of the atmosphere for a given True Solar Time.
	//
	// It is calculated via the solar constant E_TSI - the annual average solar irradiance
	// at the top of the atmosphere. This is then modulated according to the eccentricity of the
	// earth's orbit on the given day to determine E_0N; which itself is subsequently modulated
	// to take into account the solar zenithal angle at the given time to determine the irradiance.
	// [2](section 3.2).
	ε := 0.03344 * math.Cos(sd.angleDayRadians-0.049)
	E_TSI := 1361.0
	E_0N := E_TSI * (1 + ε)

	sd.extraterrestrialIrradianceMax = E_0N
	sd.extraterrestrialIrradiance = max(E_0N*math.Cos(sd.zenithRadians), 0.0)

	return sd
}

// cloudCoverFactor returns a value between 0.0 and 1.0 representing the cloud cover at the given
// time and location.
// TODO: Implement cloud cover model.
// Handy blog on fake clouds https://nullprogram.com/blog/2007/11/20/

// 1. Generate FBM noise.
//
// This is a mix of spline-smoothed Gaussian noise on a few different scales,
// with more weight given to the lower frequencies.

// --- Server Implementation ----------------------------------------------------------------------

type DataPlatformDataServiceServerImpl struct{}

func NewDataPlatformDataServerImpl() *DataPlatformDataServiceServerImpl {
	return &DataPlatformDataServiceServerImpl{}
}

// --- Server Method Implementations -------------------------------------------------------------

// CreateForecast implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateForecast(
	ctx context.Context,
	req *pb.CreateForecastRequest,
) (*pb.CreateForecastResponse, error) {
	return &pb.CreateForecastResponse{
		ForecastUuid: uuid.New().String(),
	}, nil
}

// DeleteForecast implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) DeleteForecast(
	ctx context.Context,
	req *pb.DeleteForecastRequest,
) (*pb.DeleteForecastResponse, error) {
	return &pb.DeleteForecastResponse{}, nil
}

// CreateForecaster implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateForecaster(
	ctx context.Context,
	req *pb.CreateForecasterRequest,
) (*pb.CreateForecasterResponse, error) {
	return &pb.CreateForecasterResponse{
		Forecaster: &pb.Forecaster{
			ForecasterName:    req.Name,
			ForecasterVersion: req.Version,
		},
	}, nil
}

// ListForecasters implements dp.DataPlatformDataServiceServer.
func (s *DataPlatformDataServiceServerImpl) ListForecasters(
	ctx context.Context,
	req *pb.ListForecastersRequest,
) (*pb.ListForecastersResponse, error) {
	forecaster_names := []string{"DummyForecaster", "FakeForecaster"}
	if len(req.ForecasterNamesFilter) != 0 {
		forecaster_names = req.ForecasterNamesFilter
	}

	num_versions := 5
	if req.LatestVersionsOnly {
		num_versions = 1
	}

	forecasters := make([]*pb.Forecaster, num_versions*len(forecaster_names))

	for _, name := range forecaster_names {
		for i := range num_versions {
			forecasters = append(forecasters, &pb.Forecaster{
				ForecasterName:    name,
				ForecasterVersion: fmt.Sprintf("v1.%d.0", num_versions-i),
			})
		}
	}

	return &pb.ListForecastersResponse{
		Forecasters: forecasters,
	}, nil
}

// CreateLocation implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateLocation(
	ctx context.Context,
	req *pb.CreateLocationRequest,
) (*pb.CreateLocationResponse, error) {
	return &pb.CreateLocationResponse{
		LocationUuid:           uuid.New().String(),
		LocationName:           req.LocationName,
		EffectiveCapacityWatts: req.EffectiveCapacityWatts,
	}, nil
}

// CreateLocationEnergySource implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateLocationEnergySource(
	ctx context.Context,
	req *pb.CreateLocationEnergySourceRequest,
) (*pb.CreateLocationEnergySourceResponse, error) {
	return &pb.CreateLocationEnergySourceResponse{
		LocationUuid:           req.LocationUuid,
		EnergySource:           req.EnergySource,
		EffectiveCapacityWatts: req.EffectiveCapacityWatts,
	}, nil
}

// UpdateLocation implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) UpdateLocation(
	ctx context.Context,
	req *pb.UpdateLocationRequest,
) (*pb.UpdateLocationResponse, error) {
	cp := uint64(524e6)
	if req.NewEffectiveCapacityWatts != nil {
		cp = *req.NewEffectiveCapacityWatts
	}

	return &pb.UpdateLocationResponse{
		LocationUuid:           req.LocationUuid,
		EffectiveCapacityWatts: cp,
		LocationName:           "DummyLocation",
	}, nil
}

// UpdateLocationOwner implements [dp.DataPlatformDataServiceServer].
func (d *DataPlatformDataServiceServerImpl) UpdateLocationOwner(
	ctx context.Context,
	req *pb.UpdateLocationOwnerRequest,
) (*pb.UpdateLocationOwnerResponse, error) {
	return &pb.UpdateLocationOwnerResponse{
		LocationUuid:   uuid.New().String(),
		OrganisationId: req.NewOrganisationId,
	}, nil
}

// BatchUpdateLocationCapacity implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) BatchUpdateLocationCapacity(
	ctx context.Context,
	req *pb.BatchUpdateLocationCapacityRequest,
) (*pb.BatchUpdateLocationCapacityResponse, error) {
	return &pb.BatchUpdateLocationCapacityResponse{
		UpdatedCount:   uint32(len(req.Updates)),
		UnchangedCount: 0,
	}, nil
}

// CreateObservations implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateObservations(
	ctx context.Context,
	req *pb.CreateObservationsRequest,
) (*pb.CreateObservationsResponse, error) {
	return &pb.CreateObservationsResponse{}, nil
}

// GetLatestObservations implements dp.DataPlatformDataServiceServer.
func (s *DataPlatformDataServiceServerImpl) GetLatestObservations(
	ctx context.Context,
	req *pb.GetLatestObservationsRequest,
) (*pb.GetLatestObservationsResponse, error) {
	if req.PivotTimestampUtc == nil {
		req.PivotTimestampUtc = timestamppb.New(time.Now().UTC())
	}

	observations := make([]*pb.GetLatestObservationsResponse_Observation, len(req.LocationUuids))
	for i := range observations {
		observations[i] = &pb.GetLatestObservationsResponse_Observation{
			LocationUuid:           req.LocationUuids[i],
			TimestampUtc:           req.PivotTimestampUtc,
			ValueFraction:          0.75,
			EffectiveCapacityWatts: 150e6,
		}
	}

	return &pb.GetLatestObservationsResponse{
		Observations: observations,
	}, nil
}

// CreateMarket implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateMarket(
	ctx context.Context,
	req *pb.CreateMarketRequest,
) (*pb.CreateMarketResponse, error) {
	return &pb.CreateMarketResponse{
		MarketUuid:   uuid.New().String(),
		MarketName:   req.Name,
		CurrencyCode: req.CurrencyCode,
		CountryCode:  req.CountryCode,
	}, nil
}

// ListMarkets implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) ListMarkets(
	ctx context.Context,
	req *pb.ListMarketsRequest,
) (*pb.ListMarketsResponse, error) {
	markets := make([]*pb.ListMarketsResponse_MarketSummary, 3)

	if len(req.MarketNamesFilter) != 0 {
		markets = make([]*pb.ListMarketsResponse_MarketSummary, len(req.MarketNamesFilter))
	}

	for i := range markets {
		name := fmt.Sprintf("DummyMarket%d", i)
		if len(req.MarketNamesFilter) != 0 {
			name = req.MarketNamesFilter[i]
		}

		markets[i] = &pb.ListMarketsResponse_MarketSummary{
			MarketUuid:   uuid.New().String(),
			MarketName:   name,
			CurrencyCode: "EUR",
			CountryCode:  "NL",
		}
	}

	return &pb.ListMarketsResponse{
		Markets: markets,
	}, nil
}

// CreateEnergyPrices implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateEnergyPrices(
	ctx context.Context,
	req *pb.CreateEnergyPricesRequest,
) (*pb.CreateEnergyPricesResponse, error) {
	return &pb.CreateEnergyPricesResponse{}, nil
}

// GetEnergyPricesAsTimeseries implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetEnergyPricesAsTimeseries(
	ctx context.Context,
	req *pb.GetEnergyPricesAsTimeseriesRequest,
) (*pb.GetEnergyPricesAsTimeseriesResponse, error) {
	start := req.TimeWindow.StartTimestampUtc.AsTime()
	end := req.TimeWindow.EndTimestampUtc.AsTime()

	values := make([]*pb.GetEnergyPricesAsTimeseriesResponse_Value, 0)

	for t := start.Truncate(time.Hour); !t.After(end); t = t.Add(time.Hour) {
		values = append(values, &pb.GetEnergyPricesAsTimeseriesResponse_Value{
			TimestampUtc:        timestamppb.New(t),
			ResolutionMins:      60,
			PricePerMwh:         50 + 40*math.Sin(float64(t.Hour())*math.Pi/12),
			CreatedTimestampUtc: timestamppb.New(start),
		})
	}

	return &pb.GetEnergyPricesAsTimeseriesResponse{
		MarketName:   req.MarketName,
		CurrencyCode: "EUR",
		CountryCode:  "NL",
		Values:       values,
	}, nil
}

// CreateObserver implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) CreateObserver(
	ctx context.Context,
	req *pb.CreateObserverRequest,
) (*pb.CreateObserverResponse, error) {
	return &pb.CreateObserverResponse{
		ObserverUuid: uuid.New().String(),
		ObserverName: req.Name,
	}, nil
}

// ListObservers implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) ListObservers(
	ctx context.Context,
	req *pb.ListObserversRequest,
) (*pb.ListObserversResponse, error) {
	observers := make([]*pb.ListObserversResponse_ObserverSummary, 3)

	if len(req.ObserverNamesFilter) != 0 {
		observers = make([]*pb.ListObserversResponse_ObserverSummary, len(req.ObserverNamesFilter))
	}

	for i := range observers {
		name := fmt.Sprintf("DummyObserver%d", i)
		if len(req.ObserverNamesFilter) != 0 {
			name = req.ObserverNamesFilter[i]
		}

		observers[i] = &pb.ListObserversResponse_ObserverSummary{
			ObserverUuid: uuid.New().String(),
			ObserverName: name,
		}
	}

	return &pb.ListObserversResponse{
		Observers: observers,
	}, nil
}

// GetForecastAsTimeseries implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetForecastAsTimeseries(
	ctx context.Context,
	req *pb.GetForecastAsTimeseriesRequest,
) (*pb.GetForecastAsTimeseriesResponse, error) {
	var values []*pb.GetForecastAsTimeseriesResponse_Value

	t := req.TimeWindow.StartTimestampUtc.AsTime()
	for req.TimeWindow.EndTimestampUtc.AsTime().Sub(t) > 0 {
		sd := determineIrradiance(t, randomUkLngLat())

		values = append(values, &pb.GetForecastAsTimeseriesResponse_Value{
			TargetTimestampUtc: timestamppb.New(t),
			P50ValueFraction:   float32(sd.normalizedIrradiance()) * 1.00,
			OtherStatisticsFractions: map[string]float32{
				"p10": float32(sd.normalizedIrradiance()) * 0.95,
				"p90": float32(sd.normalizedIrradiance()) * 1.05,
			},
			EffectiveCapacityWatts: 150e6,
			InitializationTimestampUtc: timestamppb.New(
				t.Add(-time.Duration(req.HorizonMins) * time.Minute),
			),
			CreatedTimestampUtc: timestamppb.New(
				t.Add(-time.Duration(req.HorizonMins) * 3 * time.Minute),
			),
		})
		t = t.Add(30 * time.Minute)
	}

	return &pb.GetForecastAsTimeseriesResponse{
		LocationUuid: req.LocationUuid,
		LocationName: "DummyLocation",
		Values:       values,
	}, nil
}

// GetForecastAtTimestamp implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetForecastAtTimestamp(
	ctx context.Context,
	req *pb.GetForecastAtTimestampRequest,
) (*pb.GetForecastAtTimestampResponse, error) {
	if req.TimestampUtc == nil {
		req.TimestampUtc = timestamppb.New(time.Now().UTC().Truncate(time.Minute))
	}

	values := make([]*pb.GetForecastAtTimestampResponse_Value, len(req.LocationUuids))
	for i := range values {
		ll := randomUkLngLat()
		sd := determineIrradiance(req.TimestampUtc.AsTime(), ll)
		irr := float32(sd.normalizedIrradiance())

		values[i] = &pb.GetForecastAtTimestampResponse_Value{
			LocationUuid: req.LocationUuids[i],
			LocationName: fmt.Sprintf("DummyLocation%d", i),
			Latlng: &pb.LatLng{
				Latitude:  float32(ll.latDegs),
				Longitude: float32(ll.lonDegs),
			},
			ValueFraction: irr,
			OtherStatisticsFractions: map[string]float32{
				"p10": irr * 0.95,
				"p90": irr * 1.05,
			},
			EffectiveCapacityWatts: 150e6,
		}
	}

	return &pb.GetForecastAtTimestampResponse{
		TimestampUtc: req.TimestampUtc,
		Values:       values,
	}, nil
}

// GetLatestForecasts implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetLatestForecasts(
	ctx context.Context,
	req *pb.GetLatestForecastsRequest,
) (*pb.GetLatestForecastsResponse, error) {
	forecasts := make([]*pb.GetLatestForecastsResponse_Forecast, 5)

	if req.PivotTimestampUtc == nil {
		req.PivotTimestampUtc = timestamppb.New(time.Now().UTC())
	}

	for i := range forecasts {
		forecasts[i] = &pb.GetLatestForecastsResponse_Forecast{
			InitializationTimestampUtc: timestamppb.New(
				req.PivotTimestampUtc.AsTime().Add(-time.Duration(i) * time.Hour),
			),
			CreatedTimestampUtc: timestamppb.New(
				req.PivotTimestampUtc.AsTime().
					Add(-time.Duration(i) * time.Hour).
					Truncate(time.Hour),
			),
			Forecaster: &pb.Forecaster{
				ForecasterName:    "DummyForecaster",
				ForecasterVersion: "v1.0.0",
			},
			LocationUuid: uuid.New().String(),
		}
	}

	return &pb.GetLatestForecastsResponse{
		Forecasts: forecasts,
	}, nil
}

// GetLocation implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetLocation(
	ctx context.Context,
	req *pb.GetLocationRequest,
) (*pb.GetLocationResponse, error) {
	var geometryWkb []byte
	if req.IncludeGeometry {
		geometryWkb = []byte("POLYGON((30 10, 40 40, 20 40, 10 20, 30 10))")
	}

	ll := randomUkLngLat()

	return &pb.GetLocationResponse{
		LocationUuid: req.LocationUuid,
		LocationName: "DummyLocation",
		Latlng: &pb.LatLng{
			Latitude:  float32(ll.latDegs),
			Longitude: float32(ll.lonDegs),
		},
		EffectiveCapacityWatts: 1280e3,
		Metadata:               &structpb.Struct{},
		GeometryWkb:            geometryWkb,
		CountryCode:            "GB",
	}, nil
}

// GetLocationAsTimeseries implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetLocationAsTimeseries(
	ctx context.Context,
	req *pb.GetLocationAsTimeseriesRequest,
) (*pb.GetLocationAsTimeseriesResponse, error) {
	return &pb.GetLocationAsTimeseriesResponse{
		Values: []*pb.GetLocationAsTimeseriesResponse_LocationSnapshot{
			{
				EffectiveCapacityWatts: 150e6,
				TimestampUtc:           timestamppb.New(time.Now().UTC()),
				Metadata:               &structpb.Struct{},
			},
		},
	}, nil
}

// ListLocations implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) ListLocations(
	context.Context,
	*pb.ListLocationsRequest,
) (*pb.ListLocationsResponse, error) {
	locations := make([]*pb.ListLocationsResponse_LocationSummary, 4)

	for i := range locations {
		ll := randomUkLngLat()
		locations[i] = &pb.ListLocationsResponse_LocationSummary{
			LocationUuid:           uuid.New().String(),
			LocationName:           fmt.Sprintf("DummyLocation%d", i),
			EnergySource:           pb.EnergySource_ENERGY_SOURCE_SOLAR,
			LocationType:           pb.LocationType_LOCATION_TYPE_SITE,
			EffectiveCapacityWatts: 150e6,
			Latlng: &pb.LatLng{
				Latitude:  float32(ll.latDegs),
				Longitude: float32(ll.lonDegs),
			},
		}
	}

	return &pb.ListLocationsResponse{
		Locations: locations,
	}, nil
}

// GetLocationsAsGeoJSON implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetLocationsAsGeoJSON(
	context.Context,
	*pb.GetLocationsAsGeoJSONRequest,
) (*pb.GetLocationsAsGeoJSONResponse, error) {
	panic("unimplemented")
}

// GetObservationsAsTimeseries implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetObservationsAsTimeseries(
	ctx context.Context,
	req *pb.GetObservationsAsTimeseriesRequest,
) (*pb.GetObservationsAsTimeseriesResponse, error) {
	values := make([]*pb.GetObservationsAsTimeseriesResponse_Value, 96)
	location := lnglat{lonDegs: rand.Float64()*360 - 180, latDegs: rand.Float64()*180 - 90}

	for i := range values {
		t := req.TimeWindow.StartTimestampUtc.AsTime().Add(time.Duration(i) * 30 * time.Minute)
		sd := determineIrradiance(t, location)

		values[i] = &pb.GetObservationsAsTimeseriesResponse_Value{
			TimestampUtc:           timestamppb.New(t),
			ValueFraction:          float32(sd.normalizedIrradiance()),
			EffectiveCapacityWatts: 150e6,
		}
	}

	return &pb.GetObservationsAsTimeseriesResponse{
		LocationUuid: req.LocationUuid,
		Values:       values,
	}, nil
}

func (d *DataPlatformDataServiceServerImpl) GetObservationsAtTimestamp(
	ctx context.Context,
	req *pb.GetObservationsAtTimestampRequest,
) (*pb.GetObservationsAtTimestampResponse, error) {
	values := make([]*pb.GetObservationsAtTimestampResponse_Value, len(req.LocationUuids))
	for i := range values {
		ll := randomUkLngLat()
		sd := determineIrradiance(req.TimestampUtc.AsTime(), ll)

		values[i] = &pb.GetObservationsAtTimestampResponse_Value{
			LocationUuid: req.LocationUuids[i],
			Latlng: &pb.LatLng{
				Latitude:  float32(ll.latDegs),
				Longitude: float32(ll.lonDegs),
			},
			ValueFraction:          float32(sd.normalizedIrradiance()),
			EffectiveCapacityWatts: 150e6,
		}
	}

	return &pb.GetObservationsAtTimestampResponse{
		TimestampUtc: req.TimestampUtc,
		Values:       values,
	}, nil
}

// GetWeekAverageDeltas implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) GetWeekAverageDeltas(
	ctx context.Context,
	req *pb.GetWeekAverageDeltasRequest,
) (*pb.GetWeekAverageDeltasResponse, error) {
	values := make([]*pb.GetWeekAverageDeltasResponse_AverageDelta, 96)
	for i := range values {
		values[i] = &pb.GetWeekAverageDeltasResponse_AverageDelta{
			HorizonMins:            uint32(i * 30),
			DeltaFraction:          rand.Float32()*0.1 - 0.05,
			EffectiveCapacityWatts: 1000e3,
		}
	}

	return &pb.GetWeekAverageDeltasResponse{
		Deltas:        values,
		InitTimeOfDay: req.PivotTimestampUtc.AsTime().Format("15:04"),
	}, nil
}

// StreamForecastData implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) StreamForecastData(
	req *pb.StreamForecastDataRequest,
	stream grpc.ServerStreamingServer[pb.StreamForecastDataResponse],
) error {
	var initializationTimestamps []time.Time

	t := req.TimeWindow.StartTimestampUtc.AsTime()
	for t.Sub(req.TimeWindow.EndTimestampUtc.AsTime()) < 0 {
		initializationTimestamps = append(initializationTimestamps, t)
		t = t.Add(1 * time.Hour)
	}

	horizons := make([]int, 96)
	for i := range horizons {
		horizons[i] = 30 * i
	}

	const batchSize = 1000
	batch := make([]*pb.ForecastDatum, 0, batchSize)

	for _, it := range initializationTimestamps {
		for _, fc := range req.Forecasters {
			for _, lu := range req.LocationUuids {
				for _, h := range horizons {
					tt := it.Add(time.Duration(h) * time.Minute)
					sd := determineIrradiance(tt, randomUkLngLat())

					batch = append(batch, &pb.ForecastDatum{
						InitTimestamp: timestamppb.New(it),
						LocationUuid:  lu,
						ForecasterFullname: fmt.Sprintf(
							"%s:%s",
							fc.ForecasterName,
							fc.ForecasterVersion,
						),
						HorizonMins: uint32(h),
						P50Fraction: float32(sd.normalizedIrradiance()),
						OtherStatisticsFractions: map[string]float32{
							"p10": float32(sd.normalizedIrradiance()) * 0.95,
							"p90": float32(sd.normalizedIrradiance()) * 1.05,
						},
						CreatedTimestampUtc:    timestamppb.New(time.Now().UTC()),
						EffectiveCapacityWatts: 150e6,
					})

					if len(batch) >= batchSize {
						err := stream.Send(&pb.StreamForecastDataResponse{Values: batch})
						if err != nil {
							return err
						}

						batch = make([]*pb.ForecastDatum, 0, batchSize)
					}
				}
			}
		}
	}

	if len(batch) > 0 {
		err := stream.Send(&pb.StreamForecastDataResponse{Values: batch})
		if err != nil {
			return err
		}
	}

	return nil
}

// UpdateForecaster implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) UpdateForecaster(
	ctx context.Context,
	req *pb.UpdateForecasterRequest,
) (*pb.UpdateForecasterResponse, error) {
	return &pb.UpdateForecasterResponse{
		Forecaster: &pb.Forecaster{
			ForecasterName:    req.Name,
			ForecasterVersion: req.NewVersion,
		},
	}, nil
}

// StreamCreateForecasts implements dp.DataPlatformDataServiceServer.
func (s *DataPlatformDataServiceServerImpl) StreamCreateForecasts(
	stream grpc.ClientStreamingServer[pb.CreateForecastRequest, pb.StreamCreateForecastsResponse],
) error {
	return status.Errorf(codes.Unimplemented, "method StreamCreateForecasts not implemented")
}

// SetLocationComponents implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) SetLocationComponents(
	ctx context.Context,
	req *pb.SetLocationComponentsRequest,
) (*pb.SetLocationComponentsResponse, error) {
	return &pb.SetLocationComponentsResponse{
		LocationUuid: req.LocationUuid,
	}, nil
}

// DeleteLocation implements dp.DataPlatformDataServiceServer.
func (d *DataPlatformDataServiceServerImpl) DeleteLocation(
	ctx context.Context,
	req *pb.DeleteLocationRequest,
) (*pb.DeleteLocationResponse, error) {
	return &pb.DeleteLocationResponse{}, nil
}

// Compile-time check to ensure the interface is implemented fully.
var _ pb.DataPlatformDataServiceServer = (*DataPlatformDataServiceServerImpl)(nil)
