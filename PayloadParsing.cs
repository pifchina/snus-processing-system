using System;
using System.Collections.Generic;
using System.Globalization;

namespace ProcessingSystem
{
    public struct PrimePayload
    {
        public PrimePayload(int upperBoundInclusive, int threadCount)
        {
            UpperBoundInclusive = upperBoundInclusive;
            ThreadCount = threadCount;
        }

        public int UpperBoundInclusive { get; }

        public int ThreadCount { get; }
    }

    public struct IoPayload
    {
        public IoPayload(int delayMilliseconds)
        {
            DelayMilliseconds = delayMilliseconds;
        }

        public int DelayMilliseconds { get; }
    }

    public static class PayloadParsing
    {
        public static PrimePayload ParsePrime(string payload)
        {
            if (payload == null)
                throw new ArgumentNullException(nameof(payload));

            var map = ParseKeyValuePairs(payload);
            if (!map.TryGetValue("numbers", out var numbersRaw))
                throw new FormatException("Prime payload must include a 'numbers' key.");
            if (!map.TryGetValue("threads", out var threadsRaw))
                throw new FormatException("Prime payload must include a 'threads' key.");

            var upper = ParseIntToken(numbersRaw, "numbers");
            var threads = ParseIntToken(threadsRaw, "threads");
            return new PrimePayload(upper, threads);
        }

        public static IoPayload ParseIo(string payload)
        {
            if (payload == null)
                throw new ArgumentNullException(nameof(payload));

            var map = ParseKeyValuePairs(payload);
            if (!map.TryGetValue("delay", out var delayRaw))
                throw new FormatException("IO payload must include a 'delay' key.");

            var delay = ParseIntToken(delayRaw, "delay");
            return new IoPayload(delay);
        }

        private static Dictionary<string, string> ParseKeyValuePairs(string payload)
        {
            var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            var segments = payload.Split(new[] { ',' }, StringSplitOptions.RemoveEmptyEntries);
            foreach (var segment in segments)
            {
                var trimmed = segment.Trim();
                var parts = trimmed.Split(new[] { ':' }, 2);
                if (parts.Length != 2)
                    throw new FormatException("Each payload segment must be 'key:value'.");

                var key = parts[0].Trim();
                var value = parts[1].Trim();
                if (key.Length == 0)
                    throw new FormatException("Payload key cannot be empty.");

                map[key] = value;
            }

            return map;
        }

        private static int ParseIntToken(string raw, string fieldName)
        {
            var normalized = raw.Replace("_", string.Empty).Trim();
            if (normalized.Length == 0)
                throw new FormatException($"Value for '{fieldName}' is empty.");

            if (!int.TryParse(normalized, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value))
                throw new FormatException($"Value for '{fieldName}' is not a valid integer: '{raw}'.");

            return value;
        }
    }
}
