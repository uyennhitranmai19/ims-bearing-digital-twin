"""
TV2 - GraphFrames Analysis (matches TH3_GraphFrames.pdf):
  1. 4-bearing shaft vibration propagation graph -> PageRank & ConnectedComponents
  2. roller_bearing.obj 3D mesh topology graph -> BFS from Outer Race vertex
Run with: bash scripts/run_graph.sh (requires io.graphframes:graphframes-spark4_2.13:0.11.0)
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from graphframes import GraphFrame


def load_obj_graph(obj_path):
    vertices = []
    edges = set()
    v_idx = 0
    with open(obj_path, "r") as f:
        for line in f:
            line = line.strip()
            if line.startswith("v "):
                _, x, y, z = line.split()
                part = "outer" if v_idx < 144 else ("inner" if v_idx < 288 else f"roller_{(v_idx - 288) // 24}")
                vertices.append((v_idx, float(x), float(y), float(z), part))
                v_idx += 1
            elif line.startswith("f "):
                ids = [int(tok.split("/")[0]) - 1 for tok in line.split()[1:]]
                for i in range(len(ids)):
                    u, v = ids[i], ids[(i + 1) % len(ids)]
                    edges.add((u, v))
                    edges.add((v, u))
    return vertices, list(edges)


def main():
    obj_path = os.path.abspath(
        os.environ.get("OBJ_PATH", "dataset/5_3D_Models_Digital_Twin/roller_bearing.obj")
    )
    spark = (
        SparkSession.builder.appName("IMS_Bearing_GraphFrames")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Use a shared directory mounted in both spark-master and spark-worker containers
    cp_dir = os.path.abspath(os.environ.get("GRAPH_CHECKPOINT_DIR", "checkpoints/graphframes_cp"))
    os.makedirs(cp_dir, exist_ok=True)
    spark.sparkContext.setCheckpointDir(cp_dir)

    # 1. Shaft topology (4 bearings on 1 shaft)
    v_shaft = spark.createDataFrame(
        [("B1", "Bearing 1"), ("B2", "Bearing 2"), ("B3", "Bearing 3"), ("B4", "Bearing 4")],
        ["id", "name"],
    )
    e_shaft = spark.createDataFrame(
        [
            ("B1", "B2", "shaft"), ("B2", "B1", "shaft"),
            ("B2", "B3", "shaft"), ("B3", "B2", "shaft"),
            ("B3", "B4", "shaft"), ("B4", "B3", "shaft"),
        ],
        ["src", "dst", "rel"],
    )
    g_shaft = GraphFrame(v_shaft, e_shaft)
    print("=== Shaft Graph PageRank (Centrality) ===")
    g_shaft.pageRank(resetProbability=0.15, maxIter=10).vertices.orderBy(F.desc("pagerank")).show()

    # 2. 3D Mesh topology graph from roller_bearing.obj
    verts, edges = load_obj_graph(obj_path)
    v_mesh = spark.createDataFrame(verts, ["id", "x", "y", "z", "part"])
    e_mesh = spark.createDataFrame(edges, ["src", "dst"])
    g_mesh = GraphFrame(v_mesh, e_mesh)

    print(f"=== 3D Mesh Graph: {g_mesh.vertices.count()} vertices, {g_mesh.edges.count()} directed edges ===")
    cc = g_mesh.connectedComponents()
    print("=== Connected Components by Mechanical Part ===")
    cc.groupBy("component", "part").count().orderBy("component", "part").show(20)

    print("=== BFS from vertex 0 (Outer Ring) to vertex 72 (opposite side) ===")
    bfs_res = g_mesh.bfs(fromExpr="id = 0", toExpr="id = 72", maxPathLength=6)
    bfs_res.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
