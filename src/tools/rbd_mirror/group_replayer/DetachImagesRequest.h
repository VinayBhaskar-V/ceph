// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGES_REQUEST_H
#define RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGES_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/group_replayer/Types.h"
#include <deque>
#include <list>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

class Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;
template <typename> class ImageReplayer;

namespace group_replayer {

/**
 * Detaches images from a non-primary local mirror group after the primary
 * detached them from the remote group.
 *
 * Every step is idempotent. The caller persists the image list in the
 * RBD_GROUP_PENDING_DETACH group header key before sending this request and
 * removes that key only after it completed with r == 0. A crash at any point
 * therefore re-runs the remaining steps on restart.
 */
template <typename ImageCtxT = librbd::ImageCtx>
class DetachImagesRequest {
public:
  typedef std::list<std::pair<librados::IoCtx,
                              ImageReplayer<ImageCtxT>*>> ImageReplayers;

  static DetachImagesRequest* create(
      Threads<ImageCtxT>* threads, librados::IoCtx& local_io_ctx,
      const std::string& local_group_id, const std::string& global_group_id,
      ImageReplayers* image_replayers,
      const std::map<cls::rbd::GroupImageSpec, std::string>& images,
      Context* on_finish) {
    return new DetachImagesRequest(threads, local_io_ctx, local_group_id,
                                   global_group_id, image_replayers, images,
                                   on_finish);
  }

  DetachImagesRequest(
      Threads<ImageCtxT>* threads, librados::IoCtx& local_io_ctx,
      const std::string& local_group_id, const std::string& global_group_id,
      ImageReplayers* image_replayers,
      const std::map<cls::rbd::GroupImageSpec, std::string>& images,
      Context* on_finish)
    : m_threads(threads), m_local_io_ctx(local_io_ctx),
      m_local_group_id(local_group_id), m_global_group_id(global_group_id),
      m_image_replayers(image_replayers), m_on_finish(on_finish) {
    m_images.assign(images.begin(), images.end());
  }

  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * LIST_GROUP_IMAGES  (live group members, paged)
   *    |
   *    v
   * START_NEXT_IMAGE_DETACH <---------------------------\
   *    |                                                |
   *    | no more images                                 |
   *    |------------------------> NOTIFY_DETACH --> <finish>
   *    |
   *    v
   * STOP_IMAGE_REPLAYER       (erase the group ImageReplayer from
   *    |                       m_image_replayers, then stop and destroy it)
   *    |
   *    v
   * REMOVE_GROUP_IMAGE        (skip if no longer a group member)
   *    |
   *    v
   * SET_IMAGE_TYPE_STANDALONE  (mirror_image.type = STANDALONE, skip if
   *    |                        already set or mirror metadata is gone)
   *    |
   *    \-----------------------> START_NEXT_IMAGE_DETACH
   *
   * Any error completes the request with that error. The pending-detach key
   * stays in the group header so that the whole sequence is retried.
   * @endverbatim
   */

  static constexpr uint32_t MAX_RETURN = 1024;

  Threads<ImageCtxT>* m_threads;
  librados::IoCtx& m_local_io_ctx;
  std::string m_local_group_id;
  std::string m_global_group_id;
  ImageReplayers* m_image_replayers;
  Context* m_on_finish;

  std::deque<std::pair<cls::rbd::GroupImageSpec, std::string>> m_images;
  std::pair<cls::rbd::GroupImageSpec, std::string> m_image;
  // Replayer of m_image, already removed from m_image_replayers
  ImageReplayer<ImageCtxT>* m_image_replayer = nullptr;
  ImageReplayers m_stopping_replayers;

  bufferlist m_out_bl;
  cls::rbd::GroupImageSpec m_start_after;
  std::set<cls::rbd::GroupImageSpec> m_group_images;

  librados::IoCtx m_image_io_ctx;
  std::vector<std::pair<std::string, std::string>> m_detached_images;

  void list_group_images();
  void handle_list_group_images(int r);

  void start_next_image_detach();

  void stop_image_replayer();
  void handle_stop_image_replayer(int r);

  void remove_group_image();
  void handle_remove_group_image(int r);

  void set_image_type_standalone();

  void notify_detach();
  void handle_notify_detach(int r);

  void finish(int r);
};

} // namespace group_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::group_replayer::DetachImagesRequest<
  librbd::ImageCtx>;

#endif // RBD_MIRROR_GROUP_REPLAYER_DETACH_IMAGES_REQUEST_H
