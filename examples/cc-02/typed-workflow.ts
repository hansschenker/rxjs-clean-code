import type { Observable } from 'rxjs'
import { filter, map, tap } from '../../src/index.js'

export type TemperatureReading = Readonly<{
  sensorId: string
  celsius: number
}>

export type DisplayReading = Readonly<{
  sensorId: string
  fahrenheit: number
}>

export const isValidReading = (reading: TemperatureReading): boolean =>
  Number.isFinite(reading.celsius)

export const toFahrenheit = (reading: TemperatureReading): DisplayReading => ({
  sensorId: reading.sensorId,
  fahrenheit: reading.celsius * 9 / 5 + 32
})

export const createDisplayReadings = (
  readings$: Observable<TemperatureReading>,
  observeReading: (reading: DisplayReading) => void
): Observable<DisplayReading> => {
  const displayReadings$: Observable<DisplayReading> = readings$.pipe(
    filter(isValidReading),
    map(toFahrenheit),
    tap(observeReading)
  )

  return displayReadings$
}
