#include "dagflow/monitor/DagDump.h"

#include <algorithm>
#include <cctype>
#include <ostream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "dagflow/DagTask.h"
#include "dagflow/nodes/TaskGroup.h"

namespace dagflow {
namespace {

std::string sanitize(const std::string& raw) {
    std::string result;
    result.reserve(raw.size() + 1);
    for (unsigned char c : raw) {
        if (std::isalnum(c) != 0 || c == '_') {
            result.push_back(static_cast<char>(c));
        } else {
            result.push_back('_');
        }
    }
    if (result.empty() || std::isdigit(static_cast<unsigned char>(result.front())) != 0) {
        result.insert(result.begin(), 'n');
    }
    return result;
}

std::string escapeLabel(const std::string& raw) {
    std::string result;
    result.reserve(raw.size());
    for (char c : raw) {
        switch (c) {
            case '"':
                result += "\\\"";
                break;
            case '\\':
                result += "\\\\";
                break;
            case '\n':
                result += " ";
                break;
            default:
                result.push_back(c);
                break;
        }
    }
    return result;
}

struct Emitter {
    std::ostream& os;
    const PerfMap* perf;
    std::unordered_map<DagTask*, std::string> ids;
    std::unordered_set<DagTask*> visited;
    std::vector<DagTask*> order;
    std::size_t nextId = 0;
    std::size_t clusterSeq = 0;

    void emit(DagTask* task, const std::string& prefix) {
        if (task == nullptr || visited.find(task) != visited.end()) {
            return;
        }
        visited.insert(task);
        order.push_back(task);

        const std::string id = prefix + "n" + std::to_string(nextId++) + "_" +
                               sanitize(task->name());
        ids[task] = id;

        TaskGroup* group = dynamic_cast<TaskGroup*>(task);
        if (group != nullptr) {
            os << "  subgraph cluster_" << clusterSeq++ << " {\n";
            os << "    label=\"" << escapeLabel(task->name()) << "\";\n";
            for (DagTask* child : group->childTasks()) {
                emit(child, id + "_");
            }
            os << "  }\n";
            return;
        }

        std::string label = escapeLabel(task->name());
        if (task->timeoutMs() > 0) {
            label += "\\ntimeout=" + std::to_string(task->timeoutMs()) + "ms";
        }
        if (perf != nullptr) {
            auto found = perf->find(task->name());
            if (found != perf->end() && found->second.count > 0) {
                const double avg = static_cast<double>(found->second.totalUs) /
                                   static_cast<double>(found->second.count);
                label += "\\navg " + std::to_string(static_cast<int64_t>(avg)) + "us x " +
                         std::to_string(found->second.count);
            }
        }
        os << "  " << id << " [shape=box,label=\"" << label << "\"];\n";
    }
};

}  // namespace

void DagDump::toDot(const std::vector<DagTask*>& roots, std::ostream& os, const PerfMap* perf) {
    os << "digraph DagFlow {\n";
    os << "  rankdir=LR;\n";

    Emitter emitter{os, perf, {}, {}, {}, 0, 0};
    for (DagTask* root : roots) {
        emitter.emit(root, "");
    }

    for (DagTask* task : emitter.order) {
        auto target = emitter.ids.find(task);
        if (target == emitter.ids.end()) {
            continue;
        }
        for (DagTask* predecessor : task->predecessors()) {
            auto source = emitter.ids.find(predecessor);
            if (source != emitter.ids.end()) {
                os << "  " << source->second << " -> " << target->second << ";\n";
            }
        }
    }

    os << "}\n";
}

}  // namespace dagflow
