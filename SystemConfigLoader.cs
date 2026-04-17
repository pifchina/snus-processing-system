using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Xml.Linq;

namespace ProcessingSystem
{
    public static class SystemConfigLoader
    {
        private static readonly XName SystemConfigName = XName.Get("SystemConfig");
        private static readonly XName WorkerCountName = XName.Get("WorkerCount");
        private static readonly XName MaxQueueSizeName = XName.Get("MaxQueueSize");
        private static readonly XName JobsName = XName.Get("Jobs");
        private static readonly XName JobName = XName.Get("Job");

        public static SystemConfig Load(string path)
        {
            if (path == null)
                throw new ArgumentNullException(nameof(path));

            if (!File.Exists(path))
                throw new FileNotFoundException("Configuration file was not found.", path);

            var doc = XDocument.Load(path, LoadOptions.SetLineInfo);
            var root = doc.Root;
            if (root == null || root.Name != SystemConfigName)
                throw new FormatException("Root element must be 'SystemConfig'.");

            var workerCount = ReadPositiveInt(root.Element(WorkerCountName), "WorkerCount");
            var maxQueueSize = ReadPositiveInt(root.Element(MaxQueueSizeName), "MaxQueueSize");

            var jobsElement = root.Element(JobsName);
            if (jobsElement == null)
                throw new FormatException("Missing 'Jobs' element.");

            var jobs = new List<Job>();
            foreach (var jobEl in jobsElement.Elements(JobName))
            {
                var typeAttr = (string)jobEl.Attribute("Type");
                if (string.IsNullOrWhiteSpace(typeAttr))
                    throw new FormatException("Job element must have a non-empty 'Type' attribute.");

                var jobType = ParseJobType(typeAttr.Trim());

                var payload = (string)jobEl.Attribute("Payload");
                if (payload == null)
                    throw new FormatException("Job element must have a 'Payload' attribute.");

                var priorityAttr = jobEl.Attribute("Priority");
                if (priorityAttr == null)
                    throw new FormatException("Job element must have a 'Priority' attribute.");

                if (!int.TryParse(priorityAttr.Value.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var priority))
                    throw new FormatException($"Invalid Priority value: '{priorityAttr.Value}'.");

                var idAttr = jobEl.Attribute("Id");
                Guid jobId;
                if (idAttr == null || string.IsNullOrWhiteSpace(idAttr.Value))
                {
                    jobId = Guid.NewGuid();
                }
                else if (!Guid.TryParse(idAttr.Value.Trim(), out jobId))
                {
                    throw new FormatException($"Invalid Job Id (expected GUID): '{idAttr.Value}'.");
                }

                jobs.Add(new Job(jobId, jobType, payload.Trim(), priority));
            }

            return new SystemConfig(workerCount, maxQueueSize, jobs);
        }

        private static JobType ParseJobType(string value)
        {
            if (string.Equals(value, "Prime", StringComparison.OrdinalIgnoreCase))
                return JobType.Prime;
            if (string.Equals(value, "IO", StringComparison.OrdinalIgnoreCase))
                return JobType.IO;

            throw new FormatException($"Unknown job Type '{value}'. Expected 'Prime' or 'IO'.");
        }

        private static int ReadPositiveInt(XElement element, string name)
        {
            if (element == null)
                throw new FormatException($"Missing '{name}' element.");

            var text = element.Value.Trim();
            if (!int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) || value <= 0)
                throw new FormatException($"{name} must be a positive integer. Got '{element.Value}'.");

            return value;
        }
    }
}
